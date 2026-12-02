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
#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <vector>
#include "kv_transport.h"
#include "runtime/device.h"
#include "runtime/trans.h"
#include "trans_provider.h"

namespace kv {

// 序列注入的单项（fake_fault.script 按逗号拆分后逐项解析）：
// skip=true 表示该项不注入（正常执行）；isEntry=false 时 cqeStatus 为子批级
// 注入码，isEntry=true 时 entryCode 为 entry 级注入码（整批同码）。
struct FaultScriptItem {
    bool skip{false};
    bool isEntry{false};
    std::uint16_t cqeStatus{0};
    std::uint8_t entryCode{0};
};

struct FakeTransProviderConfig {
    std::string storePath{"./asu-fake-backend-store"};
    std::uint64_t latencyUs{1000};
    bool completeImmediately{false};
    std::int32_t deviceId{0};
    std::size_t workerThreads{4};

    // ---- 故障注入旋钮（缺省全关，行为与无注入完全一致）----
    // 子批级注入：完成 CQE 的状态位直接取该值（0 = 不注入）
    std::uint16_t cqeStatus{0};
    // entry 级注入（仅 BatchStore / BatchRetrieve）：check_result_buffer 完成按列表轮转
    std::vector<std::uint8_t> entryCodes{};
    // 注入预算：-1 = 全部匹配请求；>= 0 = 仅前 N 个匹配请求（重试重发是新请求）
    std::int64_t injectCount{-1};
    // 按请求序列注入（非空时优先于 cqeStatus / entryCodes / injectCount）：ok 项走正常执行
    std::vector<FaultScriptItem> script{};
    // 建链失败注入：跳过前 skip 次建链（覆盖启动建链），随后 count 次失败
    std::int64_t createFailureSkip{0};
    std::int64_t createFailureCount{0};
    // 注入的 op 开关（单/批同算一族）
    bool injectStore{true};
    bool injectLoad{true};
    bool injectDelete{true};
    bool injectQuery{true};

    // ---- QP 级注入：Send 阶段直接失败（请求不到达后端）----
    // 模式：""=off | busy(SQ 满限流) | conn_error(QP ERROR) | io_error(verbs 层错误) |
    //       internal(本地执行错误)
    std::string sendFaultMode{};
    // 注入预算：-1=全部 Send；>=0=仅前 N 次
    std::int64_t sendFaultCount{-1};
};

class FakeTransProvider : public TransProvider {
public:
    explicit FakeTransProvider(FakeTransProviderConfig config);
    ~FakeTransProvider() override;

    Status CreateConnection(const std::string&, const std::string&, uint32_t, uint32_t qpNum,
                            uint32_t, std::vector<ConnectionHandle>& handles) override;

    std::vector<Status> DeleteConnections(const std::vector<ConnectionHandle>& handles) override;

    std::vector<Status> Send(const std::vector<SendIoBatch>& ioBatches, uint32_t kernelCount,
                             uint32_t quietCount) override;

    Status RegisterMemory(const std::vector<RegisterMemoryDesc>& memoryDescs,
                          std::vector<MRHandle>& mrHandles) override;

    Status BindMemory(const std::vector<BindMemoryDesc>& memoryDescs,
                      std::vector<MRHandle>& mrHandles) override;

    std::vector<Status> UnregisterMemory(const std::vector<UnregisterMemoryDesc>& handles) override;

    Status AllocThread(uint32_t, const std::vector<uint32_t>&, std::vector<ThreadHandle>&) override;

    std::vector<Status> FreeThread(const std::vector<ThreadHandle>& threads) override;

    Status GetMemTokenId(MRHandle, uint32_t& tokenId) override;

private:
    struct IoTask {
        std::vector<std::uint32_t> request;
        std::uint64_t requestLength{0};
        std::uint32_t* flagBuffer{nullptr};
    };

    class WorkerPool;

    struct RegisteredMemory {
        std::uintptr_t providerAddr{0};
        std::uintptr_t localAddr{0};
        std::size_t size{0};
    };

    Status SetupDeviceRuntime();
    Status ResolveLocalAddress(const void* providerAddr, std::size_t size, void*& localAddr);
    void ProcessIoTask(IoTask& task);

    bool TakeInjectBudget();
    bool TakeSendFaultBudget();

    bool StoreBytes(NodeId nodeId, const BinaryKey& key, std::uint32_t offset, std::uint64_t addr,
                    std::uint32_t length);
    bool LoadBytes(NodeId nodeId, const BinaryKey& key, std::uint32_t offset, std::uint64_t addr,
                   std::uint32_t length);
    bool DeleteKey(NodeId nodeId, const BinaryKey& key);
    bool ExistsKey(NodeId nodeId, const BinaryKey& key);
    Status CompleteStore(NodeId nodeId, const std::uint32_t* request, std::uint32_t* flagBuffer);
    Status CompleteRetrieve(NodeId nodeId, const std::uint32_t* request, std::uint32_t* flagBuffer);
    Status CompleteBatchStore(NodeId nodeId, const std::uint32_t* request,
                              std::uint32_t* flagBuffer);
    Status CompleteBatchRetrieve(NodeId nodeId, const std::uint32_t* request,
                                 std::uint32_t* flagBuffer);
    Status CompleteDelete(NodeId nodeId, const std::uint32_t* request, std::uint32_t* flagBuffer);
    Status CompleteExist(NodeId nodeId, const std::uint32_t* request, std::uint32_t* flagBuffer);
    Status CompleteFakeBackendRequest(const void* sendBuffer, std::uint64_t len,
                                      std::vector<std::uint32_t>& completion);

    FakeTransProviderConfig config_;
    runtime::Device device_;
    std::unique_ptr<runtime::Trans> trans_;
    std::atomic<std::uintptr_t> nextMrHandle_{1};
    std::mutex registeredMemoryMu_;
    std::unordered_map<MRHandle, RegisteredMemory> registeredMemories_;
    std::unique_ptr<WorkerPool> workerPool_;
    std::atomic<std::int64_t> injectedCount_{0};
    std::atomic<std::uint64_t> scriptIndex_{0};
    std::atomic<std::uint64_t> createCalls_{0};
    std::atomic<std::uint64_t> sendFaultCalls_{0};
};

// 从 TransportConfig.attrs 解析后端与注入旋钮。注入键（缺省全关）：
//   fake_fault.cqe_status            = busy|write_fault|read_error|io_timeout|internal_error|
//                                      key_not_exist|…|0xNNN（子批级）
//   fake_fault.entry_codes           = 逗号分隔：retry_advised|no_retry_advised|not_found|
//                                      data_not_exist|0xN（entry 级，按 entry 轮转）
//   fake_fault.inject_count          = N（-1=全部，缺省；N>=0 仅前 N 个匹配请求）
//   fake_fault.inject_op             = 逗号分隔：store|load|delete|query|all（缺省 all）
//   fake_fault.script                = 逗号分隔按请求序列注入（优先于上面三个标量旋钮，
//                                      按序循环）：ok=正常；CQE 名或 0xNNN=子批级；
//                                      ra|no_retry|not_found|data_not_exist=entry 级
//   fake_fault.create_failure_skip   = N（前 N 次建链正常，缺省 0）
//   fake_fault.create_failure_count  = M（随后 M 次建链失败，缺省 0）
//   fake_fault.send_failure          = busy|conn_error|io_error|internal|off（QP 级：
//                                      Send 阶段直接失败，请求不到达后端；busy→SQ 满限流，
//                                      conn_error→QP ERROR 换链，io_error→verbs 层错误不换链）
//   fake_fault.send_failure_count    = N（-1=全部 Send 失败，缺省；N>=0 仅前 N 次）
FakeTransProviderConfig MakeFakeTransProviderConfig(const TransportConfig& config);

}  // namespace kv
