/**
 * MIT License
 *
 * Copyright (c) 2026 Huawei Technologies Co., Ltd. All rights reserved.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 * */
#include "fake_trans_provider.h"
#include <algorithm>
#include <array>
#include <cctype>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <deque>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <limits>
#include <shared_mutex>
#include <sstream>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>
#include "logger.h"
#include "parser_common.h"
#include "proto/kv_protocol.h"

namespace kv {
namespace {

constexpr std::uint16_t kCqeSuccess = 0x000;
constexpr std::uint16_t kCqeInternalError = 0x006;
constexpr std::uint16_t kCqeCheckResultBuffer = 0x732;
constexpr std::uint8_t kBatchEntryOk = 0x0;
constexpr std::uint8_t kBatchEntryKeyNotFound = 0x3;
constexpr std::uint8_t kDeleteEntryOk = 0x0;
constexpr std::uint8_t kDeleteEntryFailed = 0x1;
constexpr std::uint8_t kExistEntryNotExist = 0x0;
constexpr std::uint8_t kExistEntryExist = 0x1;
constexpr std::uint32_t kExistSeekControlMask = 1U << 16;
constexpr std::size_t kKeyLockCount = 256;

std::array<std::shared_mutex, kKeyLockCount> g_keyMutexes;

std::uint64_t ReadU64(std::uint32_t low, std::uint32_t high)
{
    return static_cast<std::uint64_t>(low) | (static_cast<std::uint64_t>(high) << 32);
}

std::uint32_t RequestCid(const std::uint32_t* request) { return request[0] >> 16; }

NodeId RequestAsuId(const std::uint32_t* request) { return request[1]; }

KvOpcode RequestOpcode(const std::uint32_t* request)
{
    return static_cast<KvOpcode>(request[0] & 0xFF);
}

BinaryKey ReadKey(const std::uint32_t* data)
{
    BinaryKey key{};
    std::memcpy(key.data(), data, kCacheKeySizeBytes);
    return key;
}

std::uint64_t KeyHash(const BinaryKey& key)
{
    std::uint64_t hash = 1469598103934665603ULL;
    for (auto byte : CacheKeyView(key)) {
        const auto ch = static_cast<unsigned char>(byte);
        hash ^= ch;
        hash *= 1099511628211ULL;
    }
    return hash;
}

std::string KeyFileName(const BinaryKey& key)
{
    std::ostringstream stream;
    stream << std::hex << std::setw(16) << std::setfill('0') << KeyHash(key) << ".bin";
    return stream.str();
}

std::shared_mutex& KeyMutex(const BinaryKey& key)
{
    return g_keyMutexes[KeyHash(key) % kKeyLockCount];
}

std::filesystem::path AsuRoot(const std::string& storePath, NodeId nodeId)
{
    return std::filesystem::path(storePath) / ("asu-" + std::to_string(nodeId));
}

std::filesystem::path KeyPath(const std::string& storePath, NodeId nodeId, const BinaryKey& key)
{
    return AsuRoot(storePath, nodeId) / KeyFileName(key);
}

void PackCqeHeader(std::uint32_t* flagBuffer, std::uint16_t cid, std::uint16_t status)
{
    flagBuffer[0] = 0;
    flagBuffer[1] = 0;
    flagBuffer[2] = 0;
    flagBuffer[3] = static_cast<std::uint32_t>(cid) | (static_cast<std::uint32_t>(status) << 17);
}

void PackResultBuffer4Bit(std::uint32_t* resultData, const std::vector<std::uint8_t>& results)
{
    const auto dwordCount = (results.size() + 7) / 8;
    std::fill(resultData, resultData + dwordCount, 0);
    for (std::size_t index = 0; index < results.size(); ++index) {
        resultData[index / 8] |= static_cast<std::uint32_t>(results[index] & 0xF)
                                 << ((index % 8) * 4);
    }
}

void PackResultBuffer1Bit(std::uint32_t* resultData, const std::vector<std::uint8_t>& results)
{
    const auto dwordCount = (results.size() + 31) / 32;
    std::fill(resultData, resultData + dwordCount, 0);
    for (std::size_t index = 0; index < results.size(); ++index) {
        resultData[index / 32] |= static_cast<std::uint32_t>(results[index] & 0x1) << (index % 32);
    }
}

struct BatchEntry {
    BinaryKey key{};
    std::uint32_t offset{0};
    std::uint64_t bufferAddr{0};
    std::uint32_t length{0};
};

std::vector<BatchEntry> ReadBatchEntries(const std::uint32_t* request, std::uint16_t batchNumber)
{
    std::vector<BatchEntry> entries;
    entries.reserve(batchNumber);
    for (std::uint16_t index = 0; index < batchNumber; ++index) {
        const auto* entry = request + kSqeDwordCount + index * kBatchEntryDwordCount;
        BatchEntry parsed;
        parsed.offset = entry[0];
        parsed.key = ReadKey(entry + 1);
        parsed.bufferAddr = ReadU64(entry[5], entry[6]);
        parsed.length = entry[7] & 0xFFFFFF;
        entries.emplace_back(std::move(parsed));
    }
    return entries;
}

std::vector<BinaryKey> ReadKeyEntries(const std::uint32_t* request, std::uint16_t batchNumber)
{
    std::vector<BinaryKey> keys;
    keys.reserve(batchNumber);
    for (std::uint16_t index = 0; index < batchNumber; ++index) {
        const auto* entry = request + kSqeDwordCount + index * kKeyEntryDwordCount;
        keys.emplace_back(ReadKey(entry));
    }
    return keys;
}

std::size_t CompletionDwordCount(const std::uint32_t* request)
{
    const auto opcode = RequestOpcode(request);
    if (opcode == KvOpcode::KeepAlive) { return kCqeDwordCount; }
    if (opcode == KvOpcode::Store || opcode == KvOpcode::Retrieve) { return kCqeDwordCount; }

    const auto batchNumber = static_cast<std::uint16_t>(request[10] & 0xFFFF);
    const auto resultDwordCount =
        opcode == KvOpcode::BatchStore || opcode == KvOpcode::BatchRetrieve
            ? (static_cast<std::size_t>(batchNumber) + 7) / 8
            : (static_cast<std::size_t>(batchNumber) + 31) / 32;
    return kCqeDwordCount + resultDwordCount;
}

std::size_t RequestDwordCount(const std::uint32_t* request)
{
    const auto opcode = RequestOpcode(request);
    if (opcode == KvOpcode::Store || opcode == KvOpcode::Retrieve ||
        opcode == KvOpcode::KeepAlive) {
        return kSqeDwordCount;
    }

    const auto batchNumber = static_cast<std::uint16_t>(request[10] & 0xFFFF);
    const auto entryDwordCount = opcode == KvOpcode::BatchStore || opcode == KvOpcode::BatchRetrieve
                                     ? kBatchEntryDwordCount
                                     : kKeyEntryDwordCount;
    return kSqeDwordCount + static_cast<std::size_t>(batchNumber) * entryDwordCount;
}

void PublishCompletion(std::uint32_t* flagBuffer, const std::vector<std::uint32_t>& completion)
{
    std::memcpy(flagBuffer, completion.data(), 3 * sizeof(std::uint32_t));
    if (completion.size() > kCqeDwordCount) {
        std::memcpy(flagBuffer + kCqeDwordCount, completion.data() + kCqeDwordCount,
                    (completion.size() - kCqeDwordCount) * sizeof(std::uint32_t));
    }
    __atomic_store_n(flagBuffer + 3, completion[3], __ATOMIC_RELEASE);
}

std::string ToFaultLower(std::string value)
{
    std::transform(value.begin(), value.end(), value.begin(),
                   [](unsigned char ch) { return static_cast<char>(std::tolower(ch)); });
    return value;
}

// 子批级 CQE 状态码：命名或 0x/十进制原始值（未命名原始值用于未知码兜底分支）。
std::uint16_t ParseCqeStatusValue(const std::string& value)
{
    static const std::unordered_map<std::string, std::uint16_t> kNames = {
        {"internal_error",      0x006},
        {"write_fault",         0x280},
        {"read_error",          0x281},
        {"key_not_exist",       0x701},
        {"out_of_create_size",  0x712},
        {"io_timeout",          0x716},
        {"key_already_existed", 0x723},
        {"busy",                0x731},
        {"resource_busy",       0x731},
        {"invalid_opcode",      0x001},
        {"invalid_field",       0x002},
    };
    const auto name = ToFaultLower(value);
    if (const auto iter = kNames.find(name); iter != kNames.end()) { return iter->second; }
    try {
        return static_cast<std::uint16_t>(std::stoul(value, nullptr, 0));
    } catch (const std::exception&) {
        return 0;
    }
}

// entry 级 4bit 结果码：命名或原始值，逗号分隔列表按 entry 轮转。
std::vector<std::uint8_t> ParseEntryCodeList(const std::string& value)
{
    std::vector<std::uint8_t> codes;
    static const std::unordered_map<std::string, std::uint8_t> kNames = {
        {"ok",               0x0},
        {"retry_advised",    0x1},
        {"no_retry_advised", 0x2},
        {"not_found",        0x3},
        {"key_not_found",    0x3},
        {"data_not_exist",   0x4},
    };
    for (const auto& item : SplitConfigValue(value, ',')) {
        const auto name = ToFaultLower(item);
        if (const auto iter = kNames.find(name); iter != kNames.end()) {
            codes.push_back(iter->second);
            continue;
        }
        try {
            codes.push_back(static_cast<std::uint8_t>(std::stoul(item, nullptr, 0)));
        } catch (const std::exception&) {
            // 非法项跳过：注入配置错误不阻断后端，其余项仍生效。
        }
    }
    return codes;
}

void ParseInjectOpFlags(const std::string& value, FakeTransProviderConfig& config)
{
    config.injectStore = false;
    config.injectLoad = false;
    config.injectDelete = false;
    config.injectQuery = false;
    for (const auto& item : SplitConfigValue(value, ',')) {
        const auto op = ToFaultLower(item);
        if (op == "all") {
            config.injectStore = config.injectLoad = config.injectDelete = config.injectQuery =
                true;
        } else if (op == "store") {
            config.injectStore = true;
        } else if (op == "load") {
            config.injectLoad = true;
        } else if (op == "delete") {
            config.injectDelete = true;
        } else if (op == "query") {
            config.injectQuery = true;
        }
    }
}

// 序列注入单项：ok/空/-/none=正常执行；entry 名（ra 等）=entry 级；
// 其余（CQE 名或 0x/十进制原始码）=子批级。非法项按正常执行处理。
FaultScriptItem ParseScriptItem(const std::string& item)
{
    FaultScriptItem parsed;
    const auto name = ToFaultLower(item);
    if (name.empty() || name == "ok" || name == "-" || name == "none" || name == "normal") {
        parsed.skip = true;
        return parsed;
    }
    static const std::unordered_map<std::string, std::uint8_t> kEntryNames = {
        {"ra",               0x1},
        {"retry_advised",    0x1},
        {"no_retry",         0x2},
        {"no_retry_advised", 0x2},
        {"not_found",        0x3},
        {"key_not_found",    0x3},
        {"data_not_exist",   0x4},
    };
    if (const auto iter = kEntryNames.find(name); iter != kEntryNames.end()) {
        parsed.isEntry = true;
        parsed.entryCode = iter->second;
        return parsed;
    }
    parsed.cqeStatus = ParseCqeStatusValue(item);
    if (parsed.cqeStatus == 0) { parsed.skip = true; }
    return parsed;
}

std::string EntryCodesText(const std::vector<std::uint8_t>& codes)
{
    std::ostringstream text;
    for (std::size_t index = 0; index < codes.size(); ++index) {
        if (index > 0) { text << ','; }
        text << "0x" << std::hex << static_cast<unsigned>(codes[index]);
    }
    return text.str();
}

std::string ScriptText(const std::vector<FaultScriptItem>& script)
{
    std::ostringstream text;
    for (std::size_t index = 0; index < script.size(); ++index) {
        if (index > 0) { text << ','; }
        const auto& item = script[index];
        if (item.skip) {
            text << "ok";
        } else if (item.isEntry) {
            text << "e:0x" << std::hex << static_cast<unsigned>(item.entryCode);
        } else {
            text << "0x" << std::hex << static_cast<unsigned>(item.cqeStatus);
        }
    }
    return text.str();
}

// cqe_status 配置摘要：显示实际生效的 CQE 状态码（entry 注入自动 0x732）
std::string CqeStatusText(std::uint16_t status, bool entryInjection)
{
    if (entryInjection) { return "0x732(auto)"; }
    if (status == 0) { return "unused"; }
    std::ostringstream text;
    text << "0x" << std::hex << std::setw(3) << std::setfill('0') << status;
    return text.str();
}

// QP 级 Send 故障注入的模式 → Status 映射
Status MakeSendFaultStatus(const std::string& mode)
{
    if (mode == "busy") {
        return Status::Error(StatusCode::RESOURCE_BUSY, "fake QP send queue is full");
    }
    if (mode == "conn_error") {
        return Status::Error(StatusCode::CONNECTION_ERROR, "fake QP is in ERROR state");
    }
    if (mode == "io_error") {
        return Status::Error(StatusCode::IO_ERROR, "fake verbs layer IO error");
    }
    if (mode == "internal") {
        return Status::Error(StatusCode::INTERNAL_ERROR, "fake local execution error");
    }
    return Status::Error(StatusCode::INVALID_ARGUMENT, "unknown fake send fault mode: " + mode);
}

bool OpEnabled(const FakeTransProviderConfig& config, KvOpcode opcode)
{
    switch (opcode) {
        case KvOpcode::Store:
        case KvOpcode::BatchStore: return config.injectStore;
        case KvOpcode::Retrieve:
        case KvOpcode::BatchRetrieve: return config.injectLoad;
        case KvOpcode::Delete: return config.injectDelete;
        case KvOpcode::Exist: return config.injectQuery;
        default: return false;
    }
}

}  // namespace

class FakeTransProvider::WorkerPool {
public:
    WorkerPool(FakeTransProvider& provider, std::size_t workerCount) : provider_(provider)
    {
        if (workerCount == 0) { throw std::invalid_argument("fake backend worker count is zero"); }
        workers_.reserve(workerCount);
        try {
            for (std::size_t index = 0; index < workerCount; ++index) {
                workers_.emplace_back(&WorkerPool::WorkerLoop, this);
            }
        } catch (...) {
            StopAndJoin();
            throw;
        }
    }

    ~WorkerPool() { StopAndJoin(); }

    WorkerPool(const WorkerPool&) = delete;
    WorkerPool& operator=(const WorkerPool&) = delete;

    bool Push(IoTask task)
    {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (stopping_) { return false; }
            tasks_.emplace_back(std::move(task));
            ++pendingTaskCount_;
        }
        workReady_.notify_one();
        return true;
    }

    void WaitUntilIdle()
    {
        std::unique_lock<std::mutex> lock(mutex_);
        idle_.wait(lock, [this] { return pendingTaskCount_ == 0; });
    }

private:
    void WorkerLoop()
    {
        while (true) {
            IoTask task;
            {
                std::unique_lock<std::mutex> lock(mutex_);
                workReady_.wait(lock, [this] { return stopping_ || !tasks_.empty(); });
                if (stopping_ && tasks_.empty()) { return; }
                task = std::move(tasks_.front());
                tasks_.pop_front();
            }

            provider_.ProcessIoTask(task);

            {
                std::lock_guard<std::mutex> lock(mutex_);
                --pendingTaskCount_;
                if (pendingTaskCount_ == 0) { idle_.notify_all(); }
            }
        }
    }

    void StopAndJoin()
    {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stopping_ = true;
        }
        workReady_.notify_all();
        for (auto& worker : workers_) {
            if (worker.joinable()) { worker.join(); }
        }
        workers_.clear();
    }

    FakeTransProvider& provider_;
    std::mutex mutex_;
    std::condition_variable workReady_;
    std::condition_variable idle_;
    std::deque<IoTask> tasks_;
    std::vector<std::thread> workers_;
    std::size_t pendingTaskCount_{0};
    bool stopping_{false};
};

FakeTransProviderConfig MakeFakeTransProviderConfig(const TransportConfig& config)
{
    FakeTransProviderConfig fakeConfig;
    fakeConfig.deviceId = config.deviceId < 0 ? 0 : config.deviceId;
    auto pathIter = config.attrs.find("fake_backend.path");
    if (pathIter != config.attrs.end() && !pathIter->second.empty()) {
        fakeConfig.storePath = pathIter->second;
    }
    auto latencyIter = config.attrs.find("fake_backend.latency_us");
    if (latencyIter != config.attrs.end()) {
        fakeConfig.latencyUs = static_cast<std::uint64_t>(std::stoull(latencyIter->second));
    }
    auto immediateIter = config.attrs.find("fake_backend.complete_immediately");
    if (immediateIter != config.attrs.end()) {
        fakeConfig.completeImmediately =
            immediateIter->second == "1" || immediateIter->second == "true";
    }
    auto deviceIter = config.attrs.find("fake_backend.device_id");
    if (deviceIter != config.attrs.end()) {
        fakeConfig.deviceId = static_cast<std::int32_t>(std::stol(deviceIter->second));
    }
    auto workerIter = config.attrs.find("fake_backend.worker_threads");
    if (workerIter != config.attrs.end()) {
        fakeConfig.workerThreads = static_cast<std::size_t>(std::stoull(workerIter->second));
    }
    // ---- 故障注入旋钮（fake_fault.*，缺省全关）----
    const auto read = [&config](const char* key) {
        const auto iter = config.attrs.find(key);
        return iter == config.attrs.end() ? std::string{} : iter->second;
    };
    const auto status = read("fake_fault.cqe_status");
    if (!status.empty()) { fakeConfig.cqeStatus = ParseCqeStatusValue(status); }
    const auto entryCodes = read("fake_fault.entry_codes");
    if (!entryCodes.empty()) { fakeConfig.entryCodes = ParseEntryCodeList(entryCodes); }
    const auto injectCount = read("fake_fault.inject_count");
    if (!injectCount.empty()) { fakeConfig.injectCount = std::stoll(injectCount); }
    const auto injectOp = read("fake_fault.inject_op");
    if (!injectOp.empty()) { ParseInjectOpFlags(injectOp, fakeConfig); }
    const auto script = read("fake_fault.script");
    for (const auto& item : SplitConfigValue(script, ',')) {
        fakeConfig.script.push_back(ParseScriptItem(item));
    }
    const auto createSkip = read("fake_fault.create_failure_skip");
    if (!createSkip.empty()) { fakeConfig.createFailureSkip = std::stoll(createSkip); }
    const auto createCount = read("fake_fault.create_failure_count");
    if (!createCount.empty()) { fakeConfig.createFailureCount = std::stoll(createCount); }
    const auto sendFaultMode = read("fake_fault.send_failure");
    if (!sendFaultMode.empty() && sendFaultMode != "off") {
        fakeConfig.sendFaultMode = ToFaultLower(sendFaultMode);
    }
    const auto sendFaultCount = read("fake_fault.send_failure_count");
    if (!sendFaultCount.empty()) { fakeConfig.sendFaultCount = std::stoll(sendFaultCount); }
    return fakeConfig;
}

FakeTransProvider::FakeTransProvider(FakeTransProviderConfig config)
    : config_(std::move(config)),
      workerPool_(std::make_unique<WorkerPool>(*this, config_.workerThreads))
{
    if (config_.completeImmediately) {
        KV_INFO(
            "Fake provider immediate completion is enabled; requests bypass fake-backend "
            "execution and Exist requests report all keys as missing");
    }
    // 注入配置摘要：仅在配置了任一注入旋钮时输出（不注入时零新增日志）
    if (config_.cqeStatus != 0 || !config_.entryCodes.empty() || !config_.script.empty() ||
        config_.createFailureCount > 0 || !config_.sendFaultMode.empty()) {
        KV_INFO(
            "Fake provider fault injection enabled: cqe_status={} entry_codes=[{}] "
            "inject_count={} script=[{}] create_failure(skip/count)={}/{} "
            "inject_op(store/load/delete/query)={}/{}/{}/{} "
            "send_failure(mode/count)={}/{}",
            CqeStatusText(config_.cqeStatus, !config_.entryCodes.empty()),
            EntryCodesText(config_.entryCodes), config_.injectCount, ScriptText(config_.script),
            config_.createFailureSkip, config_.createFailureCount, config_.injectStore,
            config_.injectLoad, config_.injectDelete, config_.injectQuery,
            config_.sendFaultMode.empty() ? "off" : config_.sendFaultMode, config_.sendFaultCount);
    }
    if (SetupDeviceRuntime().ok()) { trans_ = device_.MakeTrans(); }
}

bool FakeTransProvider::TakeInjectBudget()
{
    if (config_.injectCount < 0) { return true; }
    return injectedCount_.fetch_add(1, std::memory_order_relaxed) < config_.injectCount;
}

bool FakeTransProvider::TakeSendFaultBudget()
{
    if (config_.sendFaultCount < 0) { return true; }
    return sendFaultCalls_.fetch_add(1, std::memory_order_relaxed) <
           static_cast<std::uint64_t>(config_.sendFaultCount);
}

FakeTransProvider::~FakeTransProvider() = default;

Status FakeTransProvider::SetupDeviceRuntime()
{
    const auto deviceId = config_.deviceId < 0 ? 0 : config_.deviceId;
    thread_local std::int32_t readyDeviceId = -1;
    if (readyDeviceId == deviceId) { return Status::OK(); }

    const auto initStatus = device_.Init();
    if (!initStatus.ok()) {
        return Status::Error(StatusCode::INTERNAL_ERROR,
                             "ASU fake backend Device::Init failed: " + initStatus.message);
    }

    const auto setupStatus = device_.Setup(deviceId);
    if (!setupStatus.ok()) {
        return Status::Error(StatusCode::INTERNAL_ERROR,
                             "ASU fake backend Device::Setup failed: device_id=" +
                                 std::to_string(deviceId) + " message=" + setupStatus.message);
    }
    readyDeviceId = deviceId;
    return Status::OK();
}

Status FakeTransProvider::ResolveLocalAddress(const void* providerAddr, std::size_t size,
                                              void*& localAddr)
{
    const auto address = reinterpret_cast<std::uintptr_t>(providerAddr);
    std::lock_guard<std::mutex> lock(registeredMemoryMu_);
    for (const auto& item : registeredMemories_) {
        const auto& memory = item.second;
        if (address < memory.providerAddr) { continue; }
        const auto offset = address - memory.providerAddr;
        if (offset > memory.size || size > memory.size - offset) { continue; }
        localAddr = reinterpret_cast<void*>(memory.localAddr + offset);
        return Status::OK();
    }
    localAddr = nullptr;
    return Status::Error(StatusCode::BUFFER_NOT_REGISTERED,
                         "fake backend IO buffer is not registered");
}

bool FakeTransProvider::StoreBytes(NodeId nodeId, const BinaryKey& key, std::uint32_t offset,
                                   std::uint64_t addr, std::uint32_t length)
{
    std::unique_lock<std::shared_mutex> keyLock(KeyMutex(key));
    if (trans_ == nullptr) {
        KV_ERROR("ASU fake backend trans not initialized nodeId={} key={} addr={} length={}.",
                 nodeId, CacheKeyToHex(key), addr, length);
        return false;
    }
    std::vector<char> buffer(length);
    const auto copyStatus =
        trans_->DeviceToHost(reinterpret_cast<void*>(addr), buffer.data(), length);
    if (!copyStatus.ok()) {
        KV_ERROR(
            "ASU fake backend device-to-host copy failed nodeId={} key={} addr={} length={} "
            "message={}.",
            nodeId, CacheKeyToHex(key), addr, length, copyStatus.message);
        return false;
    }

    std::filesystem::create_directories(AsuRoot(config_.storePath, nodeId));
    const auto path = KeyPath(config_.storePath, nodeId, key);
    std::fstream output(path, std::ios::binary | std::ios::in | std::ios::out);
    if (!output) {
        std::ofstream create(path, std::ios::binary);
        create.close();
        output.open(path, std::ios::binary | std::ios::in | std::ios::out);
    }
    if (!output) {
        KV_ERROR("ASU fake backend failed to open store file nodeId={} key={} path={}.", nodeId,
                 CacheKeyToHex(key), path.string());
        return false;
    }
    output.seekp(static_cast<std::streamoff>(offset), std::ios::beg);
    if (!output) {
        KV_ERROR("ASU fake backend failed to seek store file nodeId={} key={} path={} offset={}.",
                 nodeId, CacheKeyToHex(key), path.string(), offset);
        return false;
    }
    output.write(buffer.data(), static_cast<std::streamsize>(buffer.size()));
    return output.good();
}

bool FakeTransProvider::LoadBytes(NodeId nodeId, const BinaryKey& key, std::uint32_t offset,
                                  std::uint64_t addr, std::uint32_t length)
{
    std::shared_lock<std::shared_mutex> keyLock(KeyMutex(key));
    if (trans_ == nullptr) {
        KV_ERROR("ASU fake backend trans not initialized nodeId={} key={} addr={} length={}.",
                 nodeId, CacheKeyToHex(key), addr, length);
        return false;
    }
    const auto path = KeyPath(config_.storePath, nodeId, key);
    std::ifstream input(path, std::ios::binary);
    if (!input) {
        KV_ERROR("ASU fake backend failed to open load file nodeId={} key={} path={}.", nodeId,
                 CacheKeyToHex(key), path.string());
        return false;
    }
    std::vector<char> buffer(length, 0);
    input.seekg(static_cast<std::streamoff>(offset), std::ios::beg);
    if (input) {
        input.read(buffer.data(), static_cast<std::streamsize>(buffer.size()));
        const auto readCount = input.gcount();
        if (readCount < static_cast<std::streamsize>(length)) {
            std::fill(buffer.begin() + readCount, buffer.end(), 0);
        }
    }
    const auto copyStatus =
        trans_->HostToDevice(buffer.data(), reinterpret_cast<void*>(addr), length);
    if (!copyStatus.ok()) {
        KV_ERROR(
            "ASU fake backend host-to-device copy failed nodeId={} key={} addr={} length={} "
            "message={}.",
            nodeId, CacheKeyToHex(key), addr, length, copyStatus.message);
        return false;
    }
    return true;
}

bool FakeTransProvider::DeleteKey(NodeId nodeId, const BinaryKey& key)
{
    std::unique_lock<std::shared_mutex> keyLock(KeyMutex(key));
    std::error_code errorCode;
    std::filesystem::remove(KeyPath(config_.storePath, nodeId, key), errorCode);
    return !errorCode;
}

bool FakeTransProvider::ExistsKey(NodeId nodeId, const BinaryKey& key)
{
    std::shared_lock<std::shared_mutex> keyLock(KeyMutex(key));
    std::error_code errorCode;
    return std::filesystem::exists(KeyPath(config_.storePath, nodeId, key), errorCode);
}

Status FakeTransProvider::CompleteStore(NodeId nodeId, const std::uint32_t* request,
                                        std::uint32_t* flagBuffer)
{
    const auto cid = static_cast<std::uint16_t>(RequestCid(request));
    const auto bufferAddr = ReadU64(request[6], request[7]);
    const auto bufferLength = request[8] & 0xFFFFFF;
    const auto offset = request[10];
    const auto key = ReadKey(request + 12);
    const auto status = StoreBytes(nodeId, key, offset, bufferAddr, bufferLength)
                            ? kCqeSuccess
                            : kCqeCheckResultBuffer;
    PackCqeHeader(flagBuffer, cid, status);
    return Status::OK();
}

Status FakeTransProvider::CompleteRetrieve(NodeId nodeId, const std::uint32_t* request,
                                           std::uint32_t* flagBuffer)
{
    const auto cid = static_cast<std::uint16_t>(RequestCid(request));
    const auto bufferAddr = ReadU64(request[6], request[7]);
    const auto bufferLength = request[8] & 0xFFFFFF;
    const auto offset = request[10];
    const auto key = ReadKey(request + 12);
    const auto status = LoadBytes(nodeId, key, offset, bufferAddr, bufferLength)
                            ? kCqeSuccess
                            : kCqeCheckResultBuffer;
    PackCqeHeader(flagBuffer, cid, status);
    return Status::OK();
}

Status FakeTransProvider::CompleteBatchStore(NodeId nodeId, const std::uint32_t* request,
                                             std::uint32_t* flagBuffer)
{
    const auto cid = static_cast<std::uint16_t>(RequestCid(request));
    const auto batchNumber = static_cast<std::uint16_t>(request[10] & 0xFFFF);
    std::vector<std::uint8_t> results(batchNumber, kBatchEntryOk);

    const auto entries = ReadBatchEntries(request, batchNumber);
    for (std::size_t index = 0; index < entries.size(); ++index) {
        const auto& entry = entries[index];
        if (!StoreBytes(nodeId, entry.key, entry.offset, entry.bufferAddr, entry.length)) {
            results[index] = kBatchEntryKeyNotFound;
        }
    }

    const auto allOk = std::all_of(results.begin(), results.end(),
                                   [](std::uint8_t result) { return result == kBatchEntryOk; });
    const auto cqeStatus = allOk ? kCqeSuccess : kCqeCheckResultBuffer;
    PackCqeHeader(flagBuffer, cid, cqeStatus);
    if (!allOk) { PackResultBuffer4Bit(flagBuffer + kCqeDwordCount, results); }
    return Status::OK();
}

Status FakeTransProvider::CompleteBatchRetrieve(NodeId nodeId, const std::uint32_t* request,
                                                std::uint32_t* flagBuffer)
{
    const auto cid = static_cast<std::uint16_t>(RequestCid(request));
    const auto batchNumber = static_cast<std::uint16_t>(request[10] & 0xFFFF);
    std::vector<std::uint8_t> results(batchNumber, kBatchEntryOk);

    const auto entries = ReadBatchEntries(request, batchNumber);
    for (std::size_t index = 0; index < entries.size(); ++index) {
        const auto& entry = entries[index];
        if (!LoadBytes(nodeId, entry.key, entry.offset, entry.bufferAddr, entry.length)) {
            results[index] = kBatchEntryKeyNotFound;
        }
    }

    const auto allOk = std::all_of(results.begin(), results.end(),
                                   [](std::uint8_t result) { return result == kBatchEntryOk; });
    const auto cqeStatus = allOk ? kCqeSuccess : kCqeCheckResultBuffer;
    PackCqeHeader(flagBuffer, cid, cqeStatus);
    if (!allOk) { PackResultBuffer4Bit(flagBuffer + kCqeDwordCount, results); }
    return Status::OK();
}

Status FakeTransProvider::CompleteDelete(NodeId nodeId, const std::uint32_t* request,
                                         std::uint32_t* flagBuffer)
{
    const auto cid = static_cast<std::uint16_t>(RequestCid(request));
    const auto batchNumber = static_cast<std::uint16_t>(request[10] & 0xFFFF);
    std::vector<std::uint8_t> results(batchNumber, kDeleteEntryOk);

    const auto keys = ReadKeyEntries(request, batchNumber);
    for (std::size_t index = 0; index < keys.size(); ++index) {
        if (!DeleteKey(nodeId, keys[index])) { results[index] = kDeleteEntryFailed; }
    }

    const auto allOk = std::all_of(results.begin(), results.end(),
                                   [](std::uint8_t result) { return result == kDeleteEntryOk; });
    const auto cqeStatus = allOk ? kCqeSuccess : kCqeCheckResultBuffer;
    PackCqeHeader(flagBuffer, cid, cqeStatus);
    if (!allOk) { PackResultBuffer1Bit(flagBuffer + kCqeDwordCount, results); }
    return Status::OK();
}

Status FakeTransProvider::CompleteExist(NodeId nodeId, const std::uint32_t* request,
                                        std::uint32_t* flagBuffer)
{
    const auto cid = static_cast<std::uint16_t>(RequestCid(request));
    const auto batchNumber = static_cast<std::uint16_t>(request[10] & 0xFFFF);
    std::vector<std::uint8_t> results(batchNumber, kExistEntryNotExist);
    std::uint16_t existingKeyNumber = 0;
    const bool useSeekControl = (request[10] & kExistSeekControlMask) != 0;

    const auto keys = ReadKeyEntries(request, batchNumber);
    for (std::size_t index = 0; index < keys.size(); ++index) {
        if (ExistsKey(nodeId, keys[index])) {
            results[index] = kExistEntryExist;
            ++existingKeyNumber;
        } else if (!useSeekControl) {
            break;
        }
    }

    const auto allExist = existingKeyNumber == batchNumber;
    const auto cqeStatus = allExist ? kCqeSuccess : kCqeCheckResultBuffer;
    PackCqeHeader(flagBuffer, cid, cqeStatus);
    flagBuffer[0] = existingKeyNumber;
    if (!allExist) { PackResultBuffer1Bit(flagBuffer + kCqeDwordCount, results); }
    return Status::OK();
}

Status FakeTransProvider::CompleteFakeBackendRequest(const void* sendBuffer, std::uint64_t len,
                                                     std::vector<std::uint32_t>& completion)
{
    if (!config_.completeImmediately && config_.latencyUs > 0) {
        std::this_thread::sleep_for(std::chrono::microseconds(config_.latencyUs));
    }

    if (sendBuffer == nullptr || len < kSqeDwordCount * sizeof(std::uint32_t)) {
        return Status::Error(StatusCode::INVALID_ARGUMENT, "fake backend send buffer is empty");
    }

    const auto* request = reinterpret_cast<const std::uint32_t*>(sendBuffer);
    const auto opcode = RequestOpcode(request);

    // ---- 故障注入：命中的匹配请求不执行后端，直接合成注入完成 ----
    // 序列模式（script 非空）优先于标量旋钮：匹配 op 的请求按序取项并循环，
    // ok 项走正常执行；entry 项仅对 BatchStore / BatchRetrieve 生效（其他 op
    // 降级为不注入）。标量模式（cqeStatus / entryCodes）受 inject_count 预算
    // 约束。两种模式均补齐该请求期望的完成长度并整体置零，避免客户端解到
    // 上一请求的残留结果区。注入全关（缺省）时此分支恒为假，行为与原版一致。
    bool inject = false;
    bool injectEntry = false;
    std::uint16_t injectStatus = 0;
    std::uint8_t injectEntryCode = 0;
    std::uint64_t injectSeq = 0;
    if (!config_.script.empty()) {
        if (OpEnabled(config_, opcode)) {
            injectSeq = scriptIndex_.fetch_add(1, std::memory_order_relaxed);
            const auto& item = config_.script[injectSeq % config_.script.size()];
            if (!item.skip) {
                inject = true;
                injectEntry = item.isEntry;
                injectEntryCode = item.entryCode;
                injectStatus = item.cqeStatus;
                if (injectEntry &&
                    !(opcode == KvOpcode::BatchStore || opcode == KvOpcode::BatchRetrieve)) {
                    inject = false;
                }
            }
        }
    } else {
        const bool wantsEntry = config_.cqeStatus == 0 && !config_.entryCodes.empty();
        const bool batchEntryOp =
            opcode == KvOpcode::BatchStore || opcode == KvOpcode::BatchRetrieve;
        if ((config_.cqeStatus != 0 || wantsEntry) && OpEnabled(config_, opcode) &&
            (!wantsEntry || batchEntryOp) && TakeInjectBudget()) {
            inject = true;
            injectEntry = wantsEntry;
            injectStatus = config_.cqeStatus;
            injectSeq = static_cast<std::uint64_t>(injectedCount_.load(std::memory_order_relaxed));
        }
    }
    if (inject) {
        const auto batchNumber = static_cast<std::uint16_t>(request[10] & 0xFFFF);
        const auto resultDwordCount = injectEntry ? (static_cast<std::size_t>(batchNumber) + 7) / 8
                                                  : CompletionDwordCount(request) - kCqeDwordCount;
        completion.assign(kCqeDwordCount + resultDwordCount, 0);
        const auto cid = static_cast<std::uint16_t>(RequestCid(request));
        if (injectEntry) {
            PackCqeHeader(completion.data(), cid, kCqeCheckResultBuffer);
            std::vector<std::uint8_t> results(batchNumber, kBatchEntryOk);
            if (config_.script.empty()) {
                for (std::size_t index = 0; index < results.size(); ++index) {
                    results[index] = config_.entryCodes[index % config_.entryCodes.size()];
                }
            } else {
                for (std::size_t index = 0; index < results.size(); ++index) {
                    results[index] = injectEntryCode;
                }
            }
            PackResultBuffer4Bit(completion.data() + kCqeDwordCount, results);
            if (config_.script.empty()) {
                KV_INFO("Fake provider injected entry codes cid={} opcode={} batch={} codes=[{}]",
                        cid, static_cast<int>(opcode), batchNumber,
                        EntryCodesText(config_.entryCodes));
            } else {
                KV_INFO(
                    "Fake provider injected entry codes cid={} opcode={} batch={} "
                    "codes=[0x{:x}] seq={}",
                    cid, static_cast<int>(opcode), batchNumber, injectEntryCode, injectSeq);
            }
        } else {
            PackCqeHeader(completion.data(), cid, injectStatus);
            KV_INFO(
                "Fake provider injected cqe status cid={} opcode={} status=0x{:03x} "
                "injected_count={}",
                cid, static_cast<int>(opcode), injectStatus, injectSeq);
        }
        return Status::OK();
    }

    if (config_.completeImmediately) {
        const auto opcode = RequestOpcode(request);
        const auto cqeStatus = opcode == KvOpcode::Exist ? kCqeCheckResultBuffer : kCqeSuccess;
        const auto completionDwordCount =
            opcode == KvOpcode::Exist ? CompletionDwordCount(request) : kCqeDwordCount;
        completion.assign(completionDwordCount, 0);
        PackCqeHeader(completion.data(), static_cast<std::uint16_t>(RequestCid(request)),
                      cqeStatus);
        return Status::OK();
    }
    completion.assign(CompletionDwordCount(request), 0);
    auto* flagBuffer = completion.data();
    const auto nodeId = RequestAsuId(request);
    switch (RequestOpcode(request)) {
        case KvOpcode::Store: return CompleteStore(nodeId, request, flagBuffer);
        case KvOpcode::Retrieve: return CompleteRetrieve(nodeId, request, flagBuffer);
        case KvOpcode::BatchStore: return CompleteBatchStore(nodeId, request, flagBuffer);
        case KvOpcode::BatchRetrieve: return CompleteBatchRetrieve(nodeId, request, flagBuffer);
        case KvOpcode::Delete: return CompleteDelete(nodeId, request, flagBuffer);
        case KvOpcode::Exist: return CompleteExist(nodeId, request, flagBuffer);
        case KvOpcode::KeepAlive: {
            PackCqeHeader(flagBuffer, static_cast<std::uint16_t>(RequestCid(request)), kCqeSuccess);
            return Status::OK();
        }
        default:
            return Status::Error(StatusCode::UNSUPPORTED,
                                 "fake backend does not support this ASU operation");
    }
}

Status FakeTransProvider::CreateConnection(const std::string&, const std::string&, uint32_t,
                                           uint32_t qpNum, uint32_t,
                                           std::vector<ConnectionHandle>& handles)
{
    // 建链失败注入：跳过前 skip 次（覆盖启动建链），随后 count 次失败——
    // 驱动恢复循环走"建链失败 backoff×2 下轮重试"路径。缺省 count=0 时零影响。
    if (config_.createFailureCount > 0) {
        const auto call = createCalls_.fetch_add(1, std::memory_order_relaxed);
        const auto skip = static_cast<std::uint64_t>(config_.createFailureSkip);
        const auto count = static_cast<std::uint64_t>(config_.createFailureCount);
        if (call >= skip && call < skip + count) {
            KV_INFO("Fake provider injected connection creation failure call={} skip={} count={}",
                    call, config_.createFailureSkip, config_.createFailureCount);
            return Status::Error(StatusCode::CONNECTION_ERROR,
                                 "fake provider injected connection creation failure");
        }
    }
    auto status = SetupDeviceRuntime();
    if (!status.ok()) { return status; }
    handles.clear();
    handles.reserve(qpNum);
    for (uint32_t index = 0; index < qpNum; ++index) {
        handles.push_back(reinterpret_cast<ConnectionHandle>(static_cast<std::uintptr_t>(index) +
                                                             static_cast<std::uintptr_t>(1)));
    }
    return Status::OK();
}

std::vector<Status> FakeTransProvider::DeleteConnections(
    const std::vector<ConnectionHandle>& handles)
{
    return std::vector<Status>(handles.size(), Status::OK());
}

std::vector<Status> FakeTransProvider::Send(const std::vector<SendIoBatch>& ioBatches,
                                            uint32_t kernelCount, uint32_t quietCount)
{
    (void)kernelCount;
    (void)quietCount;
    // QP 级注入：Send 阶段直接失败（请求不到达后端，客户端走传输层错误路径）
    if (!config_.sendFaultMode.empty() && TakeSendFaultBudget()) {
        const auto fault = MakeSendFaultStatus(config_.sendFaultMode);
        const auto call = sendFaultCalls_.load(std::memory_order_relaxed);
        KV_INFO(
            "Fake provider injected QP send fault mode={} call={} batches={} code={} "
            "message={}",
            config_.sendFaultMode, call, ioBatches.size(), static_cast<int>(fault.code),
            fault.message);
        return std::vector<Status>(ioBatches.size(), fault);
    }
    std::vector<Status> statuses;
    statuses.reserve(ioBatches.size());
    for (const auto& ioBatch : ioBatches) {
        if (ioBatch.sendBuffer == nullptr || ioBatch.flagBuffer == nullptr ||
            ioBatch.len < kSqeDwordCount * sizeof(std::uint32_t) ||
            ioBatch.len > std::numeric_limits<std::size_t>::max()) {
            statuses.emplace_back(
                Status::Error(StatusCode::INVALID_ARGUMENT, "fake backend IO buffer is invalid"));
            continue;
        }

        void* localSendBuffer = nullptr;
        auto status = ResolveLocalAddress(ioBatch.sendBuffer, static_cast<std::size_t>(ioBatch.len),
                                          localSendBuffer);
        if (!status.ok()) {
            statuses.emplace_back(std::move(status));
            continue;
        }

        const auto* request = static_cast<const std::uint32_t*>(localSendBuffer);
        const auto requestSize = RequestDwordCount(request) * sizeof(std::uint32_t);
        if (requestSize > ioBatch.len) {
            statuses.emplace_back(Status::Error(StatusCode::INVALID_ARGUMENT,
                                                "fake backend send buffer is truncated"));
            continue;
        }

        const auto completionSize = CompletionDwordCount(request) * sizeof(std::uint32_t);
        void* localFlagBuffer = nullptr;
        status = ResolveLocalAddress(ioBatch.flagBuffer, completionSize, localFlagBuffer);
        if (!status.ok()) {
            statuses.emplace_back(std::move(status));
            continue;
        }

        IoTask task;
        task.request.resize(ioBatch.len / sizeof(std::uint32_t) +
                            (ioBatch.len % sizeof(std::uint32_t) != 0));
        std::memcpy(task.request.data(), localSendBuffer, static_cast<std::size_t>(ioBatch.len));
        task.requestLength = ioBatch.len;
        task.flagBuffer = static_cast<std::uint32_t*>(localFlagBuffer);
        if (!workerPool_->Push(std::move(task))) {
            statuses.emplace_back(
                Status::Error(StatusCode::NOT_INITIALIZED, "fake backend worker pool is stopping"));
            continue;
        }
        statuses.emplace_back(Status::OK());
    }
    return statuses;
}

void FakeTransProvider::ProcessIoTask(IoTask& task)
{
    std::vector<std::uint32_t> completion;
    Status status;
    try {
        status = SetupDeviceRuntime();
        if (status.ok()) {
            status =
                CompleteFakeBackendRequest(task.request.data(), task.requestLength, completion);
        }
    } catch (const std::exception& error) {
        status = Status::Error(StatusCode::INTERNAL_ERROR,
                               "fake backend worker exception: " + std::string(error.what()));
    } catch (...) {
        status = Status::Error(StatusCode::INTERNAL_ERROR,
                               "fake backend worker raised an unknown exception");
    }
    if (!status.ok()) {
        completion.assign(kCqeDwordCount, 0);
        PackCqeHeader(completion.data(),
                      static_cast<std::uint16_t>(RequestCid(task.request.data())),
                      kCqeInternalError);
        KV_ERROR("ASU fake backend worker failed code={} message={}", static_cast<int>(status.code),
                 status.message);
    }
    PublishCompletion(task.flagBuffer, completion);
}

Status FakeTransProvider::RegisterMemory(const std::vector<RegisterMemoryDesc>& memoryDescs,
                                         std::vector<MRHandle>& mrHandles)
{
    mrHandles.clear();
    mrHandles.reserve(memoryDescs.size());
    std::lock_guard<std::mutex> lock(registeredMemoryMu_);
    for (const auto& desc : memoryDescs) {
        auto handle = nextMrHandle_.fetch_add(1, std::memory_order_relaxed);
        if (handle == 0) { handle = nextMrHandle_.fetch_add(1, std::memory_order_relaxed); }
        auto mrHandle = reinterpret_cast<MRHandle>(handle);
        if (desc.localAddr != 0) {
            registeredMemories_[mrHandle] = RegisteredMemory{desc.addr, desc.localAddr, desc.size};
        }
        mrHandles.push_back(mrHandle);
    }
    return Status::OK();
}

Status FakeTransProvider::BindMemory(const std::vector<BindMemoryDesc>& memoryDescs,
                                     std::vector<MRHandle>& mrHandles)
{
    mrHandles.clear();
    mrHandles.reserve(memoryDescs.size());
    std::lock_guard<std::mutex> lock(registeredMemoryMu_);
    for (const auto& desc : memoryDescs) {
        auto handle = nextMrHandle_.fetch_add(1, std::memory_order_relaxed);
        if (handle == 0) { handle = nextMrHandle_.fetch_add(1, std::memory_order_relaxed); }
        const auto mrHandle = reinterpret_cast<MRHandle>(handle);
        registeredMemories_[mrHandle] = RegisteredMemory{desc.addr, desc.addr, desc.size};
        mrHandles.emplace_back(mrHandle);
    }
    return Status::OK();
}

std::vector<Status> FakeTransProvider::UnregisterMemory(
    const std::vector<UnregisterMemoryDesc>& handles)
{
    workerPool_->WaitUntilIdle();
    std::lock_guard<std::mutex> lock(registeredMemoryMu_);
    for (const auto& desc : handles) { registeredMemories_.erase(desc.mrHandle); }
    return std::vector<Status>(handles.size(), Status::OK());
}

Status FakeTransProvider::AllocThread(uint32_t, const std::vector<uint32_t>&,
                                      std::vector<ThreadHandle>&)
{
    return Status::OK();
}

std::vector<Status> FakeTransProvider::FreeThread(const std::vector<ThreadHandle>& threads)
{
    return std::vector<Status>(threads.size(), Status::OK());
}

Status FakeTransProvider::GetMemTokenId(MRHandle, uint32_t& tokenId)
{
    tokenId = 1;
    return Status::OK();
}

}  // namespace kv
