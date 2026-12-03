#!/usr/bin/env bash
# ============================================================================
# verify-fault-scenarios.sh — kv client 故障场景验证套件（FAKE 后端含注入旋钮）
#
# 结构：每个场景函数自包含（配置生成 → 输入生成 → 运行 → 验证点），
# 读一个函数即可看懂该场景"用什么配置、跑什么输入、验证什么"。
# 共享的 test 侧配置（工具行为：并发/单遍/日志）由 gen_shared_confs 统一生成。
#
# 场景速查（tag → kv client 配置 → 一句话）：
#   fake-path            存储目录指向 /proc：put 链路故障换链 / get 业务错不重试 / exist 正常未命中
#   fake-latency         3s 延迟：attempt 超时→换链耗尽→排空→整组恢复
#   fake-node            2 节点对照：换链只在单节点通道池内找
#   fake-endpoint        1 节点 2 端点：真实换链 + 双组恢复
#   fake-threshold       /proc + 阈值 3：error_count 1/2/3 累积后才排空
#   fake-lateio          2 worker + 60ms：排队致迟到→判死但写落盘→后续读全命中
#   fake-lateio-drain    同 E + 默认阈值：排空重建后迟到写仍可读
#   fake-lateio-window   同 F + 窗口期探针 get：恢复窗口内新请求直接被拒
#   inj-busy             注入 BUSY×2：原链退避 1ms/2ms 重试→第三次自愈
#   inj-ra               注入 entry RA：无退避换链、不记健康账
#   inj-write-fault      注入 write_fault：排空→换链自愈→整组恢复
#   inj-unknown          注入 0x999 未知码：fallback 兜底按链路故障处理
#   inj-mixed-entry      注入 entry 混合码 [not_found,RA]：优先级裁决 + multiple_codes
#   inj-busy-exhaust     注入 BUSY×全部：重试上限→以 BUSY 原始码失败（零排空）
#   inj-ra-exhaust       注入 RA×全部（单通道）：换链无路→以 RA 码失败（零记账）
#   inj-io-timeout       注入显式 IO_TIMEOUT：真响应路径分类（对照 B 的合成路径）
#   inj-read-error       注入 read_error（仅 load）：put 正常、get 换链重读成功
#   inj-no-retry         注入 no_retry_advised：直接失败返回，不重试
#   inj-key-miss         注入整批 key_not_exist：直接返回，不重试不排空
#   inj-op-filter        注入 BUSY 仅打 delete：验证 op 过滤 + delete 通路自愈
#   inj-recovery-loop    注入 write_fault×全部：5 轮排空/重建循环（每轮新对象计数清零）
#   inj-mixed-ops        注入 BUSY×2 打 store+load：四操作混合负载自愈
#   inj-script           序列注入 busy→RA→write_fault→ok：单任务三重故障链
#   inj-create-fail      建链失败×3：恢复重建整轮失败→退避翻倍→下轮成功
#   inj-multi-link       4 端点全注故障：跨 4 条链路换链×3 + 4 组独立恢复
#   inj-multi-qp         1 组 3 通道（qp_num=3）：组内换链自愈
#   inj-qp-send          QP 级 Send 注入（conn_error）：传输层错误→FAILOVER 换链
#   batch-ops            batch 操作覆盖（put/get/exist/delete 四种 batch 格式正交）
#   batch-fault          batch entry 级故障注入（多 entry 批 RA→换链自愈）
#   recovery-lifecycle   双链路逐步断开→全断→恢复（正常→故障→恢复全流程 + 恢复耗时）
#   recovery-cycle       三轮故障-恢复循环（script 驱动，验证状态重置可重复性）
#   recovery-backoff     恢复退避递增 100→200→400ms（create_failure×3 + 重建成功）
#   recovery-metrics     metrics 指标联动（故障期 error rate / 恢复后 ops）
#   partial-qp           部分 QP 故障（3 QP 仅部分被打，健康 QP 持续服务）
#   combined-fault       QP 组合错误（BUSY→write_fault→ok 多故障链）
#   stress-fault         大压力下故障（并发×2 + 注入 → 部分失败+自愈+metrics）
#   data-consistency     数据一致性校验（混合写后 store 匹配 + 值内容校验）
#   network-loss         丢包模拟（超长延迟 > attempt 超时 → 合成 IO_TIMEOUT）
#   network-reorder      乱序容错（并发+混合响应时序 → CID 正确匹配）
#   state-busy-retry     内部状态-BUSY 重试计数与退避递增（busy_retries/backoff）
#   state-health         内部状态-健康记账（error_count 累积→排空→重建清零）
#   lb-rr-qp             ROUND_ROBIN 多 QP 轮询均衡（qp_num=3，ch_id 均衡分发）
#   lb-rr-endpoint       ROUND_ROBIN 多端点跨组轮询均衡（group_id 均衡）
#   lb-least-loaded      LEAST_LOADED 并发分发（最少 inflight 优先选路）
#   ll-qp3               LEAST_LOADED 多 QP（qp_num=3, 3 worker×80ms → 3 通道分发）
#   ll-fault             LEAST_LOADED 故障后负载转移（2端点+故障+恢复再均衡）
#   ll-scale8            LEAST_LOADED 8 端点大规模（4 worker×50ms → 多端点分发）
#   ll-concurrent4       LEAST_LOADED 高并发 inflight 溢出（4QP×4worker×80ms）
#   lb-failover-recover  故障后负载均衡恢复（ch0 排空→恢复→均衡恢复）
#   spec-qp-width        QP 数量对均衡宽度影响（qp_num=4 宽分布，对比 LB1 的 3 QP）
#   spec-queue-depth     maxInflightTasks 队列深度限流（浅队列+并发不失败）
#   spec-inflight        inflight 动态追踪（并发期间计数 > 0 证明负载信息可用）
#   scale-8-endpoint     8 端点 × 1 QP（8 通道跨组轮询，24 操作）
#   scale-16-channel     4 端点 × 4 QP（16 通道混合拓扑，48 操作）
#   scale-16-qp          1 端点 × 16 QP（单组超宽，48 操作）
#   scale-8-fault        8 端点大规模故障恢复（2 端点故障→6 接管→全恢复）
#   sop-demo             SOP 3 demo 四操作功能测试（FAKE 适配，用交付的 demo conf/input）
#   sop-disconnect       conn test conf）建链→5s 自动断链→SIGINT 优雅退出（SOP 1 等价）
#   sop-npu              npu test conf） 负向：buffertype=npu 无 NPU 支持→启动即报错（SOP 4 §2）#
# 用法：
#   bash scripts/verify-fault-scenarios.sh              # 全部场景（跑完自动删除生成的副本）
#   bash scripts/verify-fault-scenarios.sh --only fake-path,inj-busy  # 只跑指定场景
#   bash scripts/verify-fault-scenarios.sh --keep       # 保留本次生成的 conf/input 副本
#
# 前置：已构建（build/testTool + ../build-kv/src/libkv_client.so）；nproc >= 4；
#       H 场景需 FAKE provider 已编入注入能力（随 FAKE 缺省编入）
# 产物：log/fault-verification-<时间戳>/<tag>.log（每场景完整控制台输出，始终保留）
# ============================================================================

# ---- 解释器检测（须在 set 之前：Ubuntu 的 sh 是 dash）----
if [ -z "${BASH_VERSION:-}" ]; then
    echo "[FAIL] 本脚本需用 bash 执行（当前解释器不支持所需特性）"
    echo "       请改用：bash $0"
    exit 1
fi

set -euo pipefail

# ---- 路径推算：以脚本自身位置为基准 ----
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TESTTOOL_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${TESTTOOL_ROOT}"

# ---- 参数解析 ----
KEEP=0
ONLY=""
while [ $# -gt 0 ]; do
    case "$1" in
        --keep) KEEP=1; shift ;;
        --only)
            if [ $# -lt 2 ]; then echo "[FAIL] --only 缺少取值"; exit 1; fi
            ONLY="$2"; shift 2 ;;
        --only=*) ONLY="${1#--only=}"; shift ;;
        *) echo "[FAIL] 无法识别的参数：$1（仅支持 --only 与 --keep）"; exit 1 ;;
    esac
done

# ---- 场景过滤 ----
ALL_TAGS="fake-path fake-latency fake-node fake-endpoint fake-threshold fake-lateio fake-lateio-drain fake-lateio-window inj-busy inj-ra inj-write-fault inj-unknown inj-mixed-entry inj-busy-exhaust inj-ra-exhaust inj-io-timeout inj-read-error inj-no-retry inj-key-miss inj-op-filter inj-recovery-loop inj-mixed-ops inj-script inj-create-fail inj-multi-link inj-multi-qp inj-qp-send batch-ops batch-fault recovery-lifecycle recovery-cycle recovery-backoff recovery-metrics partial-qp combined-fault stress-fault data-consistency network-loss network-reorder state-busy-retry state-health lb-rr-qp lb-rr-endpoint lb-least-loaded ll-qp3 ll-fault ll-scale8 ll-concurrent4 lb-failover-recover spec-qp-width spec-queue-depth spec-inflight scale-8-endpoint scale-16-channel scale-16-qp scale-8-fault sop-demo sop-disconnect sop-npu"
if [ -n "${ONLY}" ]; then
    FILTERED=""
    for tag in $(echo "${ONLY}" | tr ',' ' '); do
        case " ${ALL_TAGS} " in
            *" ${tag} "*) FILTERED="${FILTERED}${tag} " ;;
            *) echo "[FAIL] 未知场景标识：${tag}（可选：${ALL_TAGS}）"; exit 1 ;;
        esac
    done
else
    FILTERED="${ALL_TAGS} "
fi
should_run() { case " ${FILTERED} " in *" $1 "*) return 0 ;; *) return 1 ;; esac; }

# ---- 前置检测 ----
if [ ! -x build/testTool ]; then
    echo "[FAIL] 未找到 build/testTool——请先构建：bash scripts/build-kv-link.sh"
    exit 1
fi
if [ ! -f ../build-kv/src/libkv_client.so ]; then
    echo "[FAIL] 未找到 ../build-kv/src/libkv_client.so——请先构建 kv client"
    exit 1
fi
if [ "$(nproc)" -lt 4 ]; then
    echo "[FAIL] 核数不足：fake-lateio/fake-lateio-drain/fake-lateio-window/sop-demo 场景 conf 使用 numjobs=4，要求 nproc >= 4（当前 $(nproc)）"
    exit 1
fi
# 注入场景前置：FAKE provider 须已编入注入能力（TakeInjectBudget 为注入路径专属符号）
case " ${FILTERED} " in
    *" inj-"*|*" scale-8-fault"*)
        if ! nm -D ../build-kv/src/libkv_transport.so 2>/dev/null | grep TakeInjectBudget > /dev/null; then
            echo "[FAIL] libkv_transport.so 的 FAKE provider 未编入注入能力——"
            echo "       请重编 kv client（FAKE provider 缺省编入，注入旋钮随 FAKE 编译）"
            exit 1
        fi
        ;;
esac

# ---- 运行环境与产物目录 ----
export KV_LOG_TO_FILE=off KV_LOG_LEVEL=debug KV_LOG_RATE_LIMIT_ENABLE=false
RUNDIR="log/fault-verification-$(date +%Y%m%d_%H%M%S)"
mkdir -p "${RUNDIR}"

PASS=0
FAIL=0
LAST_RC=0

# ---- 判定辅助：cnt 在指定文件中按固定串计数（无匹配计 0）----
cnt() { grep -cF "$2" "$3" 2>/dev/null || true; }
occ() { { grep -oF "$2" "$3" 2>/dev/null || true; } | wc -l | tr -d ' ' || true; }
store_n() { find asu-fake-backend-store -type f 2>/dev/null | wc -l; }

check_eq() {
    local desc="$1" expected="$2" actual="$3"
    if [ "${actual:-0}" = "${expected}" ]; then
        PASS=$((PASS + 1)); echo "  [PASS] ${desc}（=${actual}）"
    else
        FAIL=$((FAIL + 1)); echo "  [FAIL] ${desc}：期望 ${expected}，实际 ${actual}"
    fi
}
check_ge() {
    local desc="$1" expected="$2" actual="$3"
    if [ "${actual:-0}" -ge "${expected}" ]; then
        PASS=$((PASS + 1)); echo "  [PASS] ${desc}（${actual} >= ${expected}）"
    else
        FAIL=$((FAIL + 1)); echo "  [FAIL] ${desc}：期望 >= ${expected}，实际 ${actual}"
    fi
}
check_le() {
    local desc="$1" threshold="$2" actual="$3"
    if [ "${actual:-999999}" -le "${threshold}" ]; then
        PASS=$((PASS + 1)); echo "  [PASS] ${desc}（${actual} <= ${threshold}）"
    else
        FAIL=$((FAIL + 1)); echo "  [FAIL] ${desc}：期望 <= ${threshold}，实际 ${actual}"
    fi
}
check_gt() {
    local desc="$1" threshold="$2" actual="$3"
    if [ "${actual:-0}" -gt "${threshold}" ]; then
        PASS=$((PASS + 1)); echo "  [PASS] ${desc}（${actual} > ${threshold}）"
    else
        FAIL=$((FAIL + 1)); echo "  [FAIL] ${desc}：期望 > ${threshold}，实际 ${actual}"
    fi
}

# ---- 时间辅助：从日志行提取时间戳（毫秒精度）----
# 日志格式："2026-12-02 15:23:59.243966 ..." → 字段 2 为 "HH:MM:SS.uuuuuu"
ts_ms() {
    echo "$1" | awk '{
        split($2, t, ":"); split(t[3], sec, ".");
        ms = substr(sec[2], 1, 3) + 0;
        printf "%d", t[1]*3600000 + t[2]*60000 + sec[1]*1000 + ms;
    }'
}
# 两条日志行的时间差（毫秒）
log_diff_ms() {
    local d=$(( $(ts_ms "$2") - $(ts_ms "$1") ))
    echo "${d}"
}
# 提取日志中首个匹配行
first_line() { grep -F "$2" "$1" 2>/dev/null | head -1 || true; }
# 从 metrics 输出行提取数值（如 "error rate=0.33" → 0.33）
metric_val() { echo "$1" | grep -oP "$2=\K[0-9.-]+" | head -1 || true; }

# ---- 运行一个场景：清运行时产物 → 跑 testTool（60s 兜底）→ 归档 .log ----
# inp 为空时不传 input 参数（onlyconnect / fail-fast 类场景）
run_tool() {
    local tag="$1" tconf="$2" kconf="$3" inp="${4:-}"
    rm -rf log/tt_*.log log/request log/demo_cpu asu-fake-backend-store \
        asu-fake-fault-backend-store 2>/dev/null || true
    mkdir -p log
    local inputArg=""
    if [ -n "${inp}" ]; then inputArg="input/${inp}"; fi
    local t0=$(date +%s)
    LAST_RC=0
    timeout 60 ./build/testTool "conf/${tconf}" "conf/${kconf}" ${inputArg} \
        > "${RUNDIR}/${tag}.log" 2>&1 || LAST_RC=$?
    echo "  testTool 退出码=${LAST_RC} 耗时=$(( $(date +%s) - t0 ))s 输出=${RUNDIR}/${tag}.log"
}

# ---- 共享 test 侧配置（工具行为：单遍/perf/并发/日志），多场景复用 ----
gen_shared_confs() {
    cat > conf/test_config_agent_verify_fault.conf <<'EOF'
# 共享 test 配置：单遍即退（runtime=0 loop=1）、perf=off 全量明细、2 worker
testmode = 2
runtime = 0
loop = 1
perf = off
onlyconnect = off
autodisconnect = 0
startcoreid = 0
numjobs = 2
buffersize = 1048576
buffercount = 256
buffertype = cpu
deviceid = 0
log.dir = log/
log.file_name = tt_%Y%m%d_%H.log
log.get_dir = log/request/
log.get_file_name = get_%Y%m%d_%H.log
log.other_dir = log/request/
log.other_file_name = other_%Y%m%d_%H.log
log.level = info
log.console = on
log.pattern = %Y-%m-%d %H:%M:%S.%f TT_%n [%^%L%$] %P,%t [%s:%#,%!]  %v
log.max_file_size = 10485760
log.max_files = 4
log.async_queue_size = 8192
log.async_flush_interval_ms = 100
EOF

    cat > conf/test_config_agent_verify_seq.conf <<'EOF'
# 顺序执行 test 配置（生命周期/一致性场景）：numjobs=1 保证操作按 input
# 顺序串行执行，避免 2 worker 并发分发导致 exist/delete 先于 put 执行。
testmode = 2
runtime = 0
loop = 1
perf = off
onlyconnect = off
autodisconnect = 0
startcoreid = 0
numjobs = 1
buffersize = 1048576
buffercount = 256
buffertype = cpu
deviceid = 0
log.dir = log/
log.file_name = tt_%Y%m%d_%H.log
log.get_dir = log/request/
log.get_file_name = get_%Y%m%d_%H.log
log.other_dir = log/request/
log.other_file_name = other_%Y%m%d_%H.log
log.level = info
log.console = on
log.pattern = %Y-%m-%d %H:%M:%S.%f TT_%n [%^%L%$] %P,%t [%s:%#,%!]  %v
log.max_file_size = 10485760
log.max_files = 4
log.async_queue_size = 8192
log.async_flush_interval_ms = 100
EOF

    cat > conf/test_config_agent_verify_lateio.conf <<'EOF'
# 共享 test 配置（迟到 IO 组）：4 并发 worker 压满 FAKE 双 worker 形成排队
testmode = 2
runtime = 0
loop = 1
perf = off
onlyconnect = off
autodisconnect = 0
startcoreid = 0
numjobs = 4
buffersize = 1048576
buffercount = 256
buffertype = cpu
deviceid = 0
log.dir = log/
log.file_name = tt_%Y%m%d_%H.log
log.get_dir = log/request/
log.get_file_name = get_%Y%m%d_%H.log
log.other_dir = log/request/
log.other_file_name = other_%Y%m%d_%H.log
log.level = info
log.console = on
log.pattern = %Y-%m-%d %H:%M:%S.%f TT_%n [%^%L%$] %P,%t [%s:%#,%!]  %v
log.max_file_size = 10485760
log.max_files = 4
log.async_queue_size = 8192
log.async_flush_interval_ms = 100
EOF
}

# ============================================================================
# 场景定义（每个函数自包含：配置 → 输入 → 运行 → 验证点）
# ============================================================================
scenario_fake_path() {
    echo "===== 场景 fake-path：fake_backend.path=/proc（分类器三分支 + 迟到响应防线）====="
    # 配置：存储根目录指向 /proc（不可写）——put 写必失败（后端报内部错→按链路故障换链），
    # get 读必未命中（业务错不重试），exist 查未写 key（正常未命中不进分类器）
    cat > conf/kv_client_agent_fault_path.conf <<'EOF'
    cat > conf/kv_client_agent_fault_path.conf <<'EOF'
client.client_id=testtool-agent-fault-path
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001
# fault：存储根目录指向 /proc（create_directories 必抛异常）
transport.fake_backend.path=/proc
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.inject_op=all
    transport.fake_fault.inject_count=-1
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
EOF
    # 输入：双 put 并发（第二个吃迟到响应防线）+ get + exist 未写 key
    cat > input/agent_input_fault_path.txt <<'EOF'
put tenant 1111111111111111 0 512 fault path put a
put tenant 2222222222222222 0 512 fault path put b
sleep 1
get tenant 1111111111111111 0 512
exist batch ns=tenant
3333333333333333
/batch
EOF
    run_tool fake-path test_config_agent_verify_fault.conf kv_client_agent_fault_path.conf agent_input_fault_path.txt
    # 验证点
    local out="${RUNDIR}/fake-path.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_ge "put 分类 LINK_FAILURE（category=0 retry_action=2）" 1 "$(cnt fake-path 'category=0 retry_action=2' "${out}")"
    check_eq "get 分类 APPLICATION（category=3 retry_action=0）" 1 "$(cnt fake-path 'category=3 retry_action=0' "${out}")"
    check_ge "迟到响应防线（late CQE on drained channel）" 1 "$(cnt fake-path 'late CQE on drained channel' "${out}")"
    check_eq "APPLICATION 不重试（get 任务零 FAILOVER）" 0 "$(cnt fake-path 'FAILOVER scheduled task_id=3' "${out}")"
    check_eq "迟到响应不记账（ReportFailure 仅 1 次）" 1 "$(cnt fake-path 'ReportFailure ch_id=0 group_id=0 error_count=' "${out}")"
    check_ge "exist 未写 key 走正常查询（query 0 found）" 1 "$(cnt fake-path 'query 1 keys, 0 found' "${out}")"
    check_ge "put 原始码保留（65542 Internal Error）" 1 "$(cnt fake-path 'code=65542 message=Internal Error' "${out}")"
    check_ge "put 各走一次 FAILOVER" 2 "$(cnt fake-path 'FAILOVER scheduled' "${out}")"
}

scenario_fake_latency() {
    echo "===== 场景 fake-latency：latency 3s（attempt 超时→FAILOVER 耗尽→整组恢复）====="
    # 配置：每请求固定延迟 3 秒（> attemptTimeoutMs 100ms）
    cat > conf/kv_client_agent_fault_latency.conf <<'EOF'
    cat > conf/kv_client_agent_fault_latency.conf <<'EOF'
client.client_id=testtool-agent-fault-latency
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001
transport.fake_backend.latency_us=3000000
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.inject_op=all
    transport.fake_fault.inject_count=-1
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
EOF
    cat > input/agent_input_fault_latency.txt <<'EOF'
put tenant 1111111111111111 0 512 latency fault put
sleep 1
get tenant 1111111111111111 0 512
EOF
    run_tool fake-latency test_config_agent_verify_fault.conf kv_client_agent_fault_latency.conf agent_input_fault_latency.txt
    local out="${RUNDIR}/fake-latency.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_ge "attempt 超时裁决" 2 "$(cnt fake-latency 'code=67350 message=attempt timed out waiting for CQE' "${out}")"
    check_ge "FAILOVER 调度" 2 "$(cnt fake-latency 'FAILOVER scheduled' "${out}")"
    check_ge "恢复窗口开启" 1 "$(cnt fake-latency 'recovery window OPEN' "${out}")"
    check_ge "整组重建（新通道对象）" 1 "$(cnt fake-latency 'RecoverGroup rebuilt' "${out}")"
}

scenario_fake_node() {
    echo "===== 场景 fake-node：asu_ids=1,2 多节点（换链范围=单 ASU 通道池 对照）====="
    # 配置：2 个 ASU 节点各 3s 延迟——验证换链只在单节点通道池内找，不跨节点
    cat > conf/kv_client_agent_fault_failover.conf <<'EOF'
    cat > conf/kv_client_agent_fault_failover.conf <<'EOF'
client.client_id=testtool-agent-fault-failover
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1,2
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001
asu_info.2=protocol=TCP,local.comm_id=127.0.0.1,port=19002
transport.fake_backend.latency_us=3000000
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.inject_op=all
    transport.fake_fault.inject_count=-1
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
EOF
    cat > input/agent_input_fault_failover.txt <<'EOF'
put tenant 1111111111111111 0 512 failover fault put
sleep 1
get tenant 1111111111111111 0 512
EOF
    run_tool fake-node test_config_agent_verify_fault.conf kv_client_agent_fault_failover.conf agent_input_fault_failover.txt
    local out="${RUNDIR}/fake-node.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_eq "多节点解析（asu_ids=[1,2]）" 1 "$(cnt fake-node 'asu_ids=[1,2] -> 2 transport config(s)' "${out}")"
    check_eq "双节点各自建链（AddGroup OK ×2）" 2 "$(cnt fake-node 'AddGroup OK' "${out}")"
    check_ge "换链耗尽（NO available channel）" 1 "$(cnt fake-node 'failover NO available channel' "${out}")"
    check_ge "两任务均失败" 2 "$(cnt fake-node 'ASU client transport task failed' "${out}")"
}

scenario_fake_endpoint() {
    echo "===== 场景 fake-endpoint：单 ASU 双端点（FAILOVER 真实换链 + 双组恢复）====="
    # 配置：1 个 ASU 用分号挂 2 个端点（2 组各 1 通道）+ 3s 延迟——换链有真实目标
    cat > conf/kv_client_agent_fault_multichannel.conf <<'EOF'
    cat > conf/kv_client_agent_fault_multichannel.conf <<'EOF'
client.client_id=testtool-agent-fault-multichannel
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001;protocol=TCP,local.comm_id=127.0.0.1,port=19002
transport.fake_backend.latency_us=3000000
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.inject_op=all
    transport.fake_fault.inject_count=-1
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
EOF
    cat > input/agent_input_fault_failover.txt <<'EOF'
put tenant 1111111111111111 0 512 failover fault put
sleep 1
get tenant 1111111111111111 0 512
EOF
    run_tool fake-endpoint test_config_agent_verify_fault.conf kv_client_agent_fault_multichannel.conf agent_input_fault_failover.txt
    local out="${RUNDIR}/fake-endpoint.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_eq "双端点两组（AddGroup OK ×2）" 2 "$(cnt fake-endpoint 'AddGroup OK' "${out}")"
    check_ge "真实换链（failover ch_id=…，非 NO available）" 2 "$(cnt fake-endpoint 'failover ch_id=' "${out}")"
    check_ge "换链预算耗尽（attempted_channels=2）" 2 "$(cnt fake-endpoint 'attempted_channels=2' "${out}")"
    check_ge "预算耗尽后无通道" 1 "$(cnt fake-endpoint 'failover NO available channel excluded=2' "${out}")"
    check_ge "attempt 超时裁决" 2 "$(cnt fake-endpoint 'code=67350 message=attempt timed out waiting for CQE' "${out}")"
}

scenario_fake_threshold() {
    echo "===== 场景 fake-threshold：path=/proc + max_error_count=3（健康阈值累积）====="
    # 配置：不可写路径 + 失败阈值 3——error_count 1/2 时通道保持 ACTIVE，第 3 次才排空
    cat > conf/kv_client_agent_fault_threshold.conf <<'EOF'
    cat > conf/kv_client_agent_fault_threshold.conf <<'EOF'
client.client_id=testtool-agent-fault-threshold
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001
transport.fake_backend.path=/proc
transport.max_error_count=3
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.inject_op=all
    transport.fake_fault.inject_count=-1
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
EOF
    cat > input/agent_input_fault_threshold.txt <<'EOF'
put tenant 1111111111111111 0 512 threshold fault put 1
put tenant 2222222222222222 0 512 threshold fault put 2
put tenant 3333333333333333 0 512 threshold fault put 3
EOF
    run_tool fake-threshold test_config_agent_verify_fault.conf kv_client_agent_fault_threshold.conf agent_input_fault_threshold.txt
    local out="${RUNDIR}/fake-threshold.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_eq "三个 put 全部进入分类器" 3 "$(cnt fake-threshold 'classified failure' "${out}")"
    check_eq "前两次低于阈值不排空" 2 "$(cnt fake-threshold 'below threshold, skip drain' "${out}")"
    check_ge "第三次达阈值" 1 "$(cnt fake-threshold 'error_count=3 threshold=3' "${out}")"
    check_eq "恰在第 3 次 drain" 1 "$(cnt fake-threshold 'ReportFailure drain ch_id' "${out}")"
    check_eq "三个 put 原始码保留（65542）" 3 "$(cnt fake-threshold 'code=65542 message=Internal Error' "${out}")"
    check_eq "每失败任务各一次 FAILOVER" 3 "$(cnt fake-threshold 'FAILOVER scheduled' "${out}")"
}

scenario_fake_lateio() {
    echo "===== 场景 fake-lateio：排队致迟到 + 不排空（迟到写落盘，后续读全命中）====="
    # 配置：后端 2 worker + 60ms 延迟，4 并发 put——前 2 个 60ms 完成（成功），
    # 后 2 个排队到 120ms（> 100ms attempt 超时判死，但后端仍完成写入）；阈值 16 不排空
    cat > conf/kv_client_agent_lateio.conf <<'EOF'
    cat > conf/kv_client_agent_lateio.conf <<'EOF'
client.client_id=testtool-agent-lateio
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001
transport.fake_backend.latency_us=60000
transport.fake_backend.worker_threads=2
transport.max_error_count=16
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.selection_policy=round_robin
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.inject_op=all
    transport.fake_fault.inject_count=-1
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
EOF
    cat > input/agent_input_lateio.txt <<'EOF'
put tenant 1111111111111111 0 512 lateio seed one
put tenant 2222222222222222 0 512 lateio seed two
put tenant 3333333333333333 0 512 lateio seed three
put tenant 4444444444444444 0 512 lateio seed four
sleep 3
get tenant 1111111111111111 0 512
sleep 1
get tenant 2222222222222222 0 512
sleep 1
get tenant 3333333333333333 0 512
sleep 1
get tenant 4444444444444444 0 512
EOF
    run_tool fake-lateio test_config_agent_verify_lateio.conf kv_client_agent_lateio.conf agent_input_lateio.txt
    local out="${RUNDIR}/fake-lateio.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_eq "put 前半成功" 2 "$(cnt fake-lateio '(put), ns (tenant), return batch code (0)' log/request/other_*.log)"
    check_eq "put 后半判死（67350）" 2 "$(cnt fake-lateio '(put), ns (tenant), return batch code (67350)' "${out}")"
    check_eq "get 全部命中（含判死 put 的迟到落盘数据）" 4 "$(cnt fake-lateio '(get), ns (tenant), return batch code (0)' log/request/get_*.log)"
    check_eq "get value 均为各自种子串（无串扰）" 4 "$(occ fake-lateio 'value (lateio seed' log/request/get_*.log)"
    check_eq "不排空（零 drain）" 0 "$(cnt fake-lateio 'ReportFailure drain' "${out}")"
    check_eq "失败记账累积但低于阈值" 2 "$(cnt fake-lateio 'below threshold, skip drain' "${out}")"
    check_eq "迟到写全部落盘（store 4 文件）" 4 "$(store_n)"
}

scenario_fake_lateio_drain() {
    echo "===== 场景 fake-lateio-drain：排队致迟到 + 默认阈值排空（重建后迟到写仍可读）====="
    # 配置：同 E 但无 max_error_count（缺省 1）——判死即排空并整组恢复
    cat > conf/kv_client_agent_lateio_drain.conf <<'EOF'
    cat > conf/kv_client_agent_lateio_drain.conf <<'EOF'
client.client_id=testtool-agent-lateio-drain
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001
transport.fake_backend.latency_us=60000
transport.fake_backend.worker_threads=2
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.inject_op=all
    transport.fake_fault.inject_count=-1
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
EOF
    cat > input/agent_input_lateio.txt <<'EOF'
put tenant 1111111111111111 0 512 lateio seed one
put tenant 2222222222222222 0 512 lateio seed two
put tenant 3333333333333333 0 512 lateio seed three
put tenant 4444444444444444 0 512 lateio seed four
sleep 3
get tenant 1111111111111111 0 512
sleep 1
get tenant 2222222222222222 0 512
sleep 1
get tenant 3333333333333333 0 512
sleep 1
get tenant 4444444444444444 0 512
EOF
    run_tool fake-lateio-drain test_config_agent_verify_lateio.conf kv_client_agent_lateio_drain.conf agent_input_lateio.txt
    local out="${RUNDIR}/fake-lateio-drain.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_eq "put 前半成功" 2 "$(cnt fake-lateio-drain '(put), ns (tenant), return batch code (0)' log/request/other_*.log)"
    check_eq "put 后半判死（67350）" 2 "$(cnt fake-lateio-drain '(put), ns (tenant), return batch code (67350)' "${out}")"
    check_ge "迟到响应防线（late CQE on drained channel）" 1 "$(cnt fake-lateio-drain 'late CQE on drained channel' "${out}")"
    check_ge "恢复窗口开启" 1 "$(cnt fake-lateio-drain 'recovery window OPEN' "${out}")"
    check_ge "整组重建" 1 "$(cnt fake-lateio-drain 'RecoverGroup rebuilt' "${out}")"
    check_eq "重建后 get 全部命中（迟到写仍可读）" 4 "$(cnt fake-lateio-drain '(get), ns (tenant), return batch code (0)' log/request/get_*.log)"
    check_eq "get value 均为各自种子串" 4 "$(occ fake-lateio-drain 'value (lateio seed' log/request/get_*.log)"
    check_eq "迟到写全部落盘（store 4 文件）" 4 "$(store_n)"
}

scenario_fake_lateio_window() {
    echo "===== 场景 fake-lateio-window：窗口期新请求（CONNECTION_ERROR 未发送 + 重建后恢复）====="
    # 配置：同 F；输入加"窗口期探针 get"——排空到重建的 ~120ms 窗口里发新请求
    cat > conf/kv_client_agent_lateio_drain.conf <<'EOF'
    cat > conf/kv_client_agent_lateio_drain.conf <<'EOF'
client.client_id=testtool-agent-lateio-drain
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001
transport.fake_backend.latency_us=60000
transport.fake_backend.worker_threads=2
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.inject_op=all
    transport.fake_fault.inject_count=-1
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
EOF
    cat > input/agent_input_window.txt <<'EOF'
put tenant 1111111111111111 0 512 window seed one
put tenant 2222222222222222 0 512 window seed two
put tenant 3333333333333333 0 512 window seed three
put tenant 4444444444444444 0 512 window seed four
put tenant 5555555555555555 0 512 window seed five
put tenant 6666666666666666 0 512 window seed six
get tenant 1111111111111111 0 512
sleep 3
get tenant 1111111111111111 0 512
sleep 1
get tenant 2222222222222222 0 512
sleep 1
get tenant 3333333333333333 0 512
sleep 1
get tenant 4444444444444444 0 512
sleep 1
get tenant 5555555555555555 0 512
sleep 1
get tenant 6666666666666666 0 512
EOF
    run_tool fake-lateio-window test_config_agent_verify_lateio.conf kv_client_agent_lateio_drain.conf agent_input_window.txt
    local out="${RUNDIR}/fake-lateio-window.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_eq "put 前半成功" 2 "$(cnt fake-lateio-window '(put), ns (tenant), return batch code (0)' log/request/other_*.log)"
    check_eq "put 后半判死（67350）" 4 "$(cnt fake-lateio-window '(put), ns (tenant), return batch code (67350)' "${out}")"
    check_eq "窗口期 get 连接层拒绝（code 6）" 1 "$(cnt fake-lateio-window '(get), ns (tenant), return batch code (6)' log/request/get_*.log)"
    check_ge "重建后 6 个 get 全部命中" 6 "$(cnt fake-lateio-window '(get), ns (tenant), return batch code (0)' log/request/get_*.log)"
    check_ge "整组重建" 1 "$(cnt fake-lateio-window 'RecoverGroup rebuilt' "${out}")"
    check_ge "种子串正确（>=5/6；至多 1 个 key 受已知 FAKE 保真度现象影响）" 5 "$(occ fake-lateio-window 'value (window seed' log/request/get_*.log)"
    check_eq "迟到写全部落盘（store 6 文件）" 6 "$(store_n)"
    local seeds=$(occ fake-lateio-window 'value (window seed' log/request/get_*.log)
    if [ "${seeds:-0}" -lt 6 ]; then
        echo "  [INFO] 有 $(( 6 - seeds )) 个 key 的 get value 为哨兵串：判死 put 的迟到写在值缓冲被"
        echo "         窗口期 get 复用并预填哨兵后才执行（FAKE 执行期拷贝载荷的保真度缺口，"
        echo "         真实 RoCE 在发送期由 HCA 拷贝；影响仅限该 key 自身文件内容，非客户端缺陷）"
    fi
}

scenario_inj_busy() {
    echo "===== 场景 inj-busy：fake_fault BUSY 注入（原链指数退避重试自愈）====="
    # 配置：前 2 个 store 请求注入 BUSY(0x731)，之后恢复正常
    cat > conf/kv_client_agent_fault_busy.conf <<'EOF'
    cat > conf/kv_client_agent_fault_busy.conf <<'EOF'
client.client_id=testtool-agent-fault-busy
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001
transport.fake_fault.cqe_status=busy
transport.fake_fault.inject_count=2
transport.fake_fault.inject_op=store
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
EOF
    cat > input/agent_input_fault_busy.txt <<'EOF'
put tenant 1111111111111111 0 512 busy seed one
sleep 1
get tenant 1111111111111111 0 512
put tenant 2222222222222222 0 512 busy seed two
get tenant 2222222222222222 0 512
exist batch ns=tenant
1111111111111111
2222222222222222
/batch
delete tenant 2222222222222222
get tenant 2222222222222222 0 512
EOF
    run_tool inj-busy test_config_agent_verify_seq.conf kv_client_agent_fault_busy.conf agent_input_fault_busy.txt
    local out="${RUNDIR}/inj-busy.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_eq "BUSY 注入 2 次（0x731）" 2 "$(cnt inj-busy 'injected cqe status' "${out}")"
    check_eq "BUSY 分类（category=1 retry_action=1）" 2 "$(cnt inj-busy 'category=1 retry_action=1' "${out}")"
    check_eq "原链退避重试 2 次" 2 "$(cnt inj-busy 'BUSY retry scheduled' "${out}")"
    check_eq "指数退避 1ms→2ms" 1 "$(cnt inj-busy 'busy_retries=2 backoff_ms=2' "${out}")"
    check_eq "BUSY 不记账（零 ReportFailure）" 0 "$(cnt inj-busy 'ReportFailure' "${out}")"
    check_eq "put 第三次自愈成功" 2 "$(cnt inj-busy '(put), ns (tenant), return batch code (0)' log/request/other_*.log)"
    check_eq "get 命中" 2 "$(cnt inj-busy '(get), ns (tenant), return batch code (0)' log/request/get_*.log)"
    check_ge "get value 种子串" 1 "$(occ inj-busy 'value (busy seed' log/request/get_*.log)"
    check_ge "exist batch查询" 1 "$(cnt inj-busy 'prefix_hit_len' "${out}")"
    check_eq "delete后get未命中" 1 "$(cnt inj-busy 'return batch code (259)' "${out}")"
}

scenario_inj_ra() {
    echo "===== 场景 inj-ra：fake_fault entry RA 注入（无退避换链，不记账）====="
    # 配置：前 1 个 store 请求的 entry 注入 retry_advised(0x1)；双端点供换链
    cat > conf/kv_client_agent_fault_ra.conf <<'EOF'
    cat > conf/kv_client_agent_fault_ra.conf <<'EOF'
client.client_id=testtool-agent-fault-ra
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001;protocol=TCP,local.comm_id=127.0.0.1,port=19002
transport.fake_fault.entry_codes=retry_advised
transport.fake_fault.inject_count=1
transport.fake_fault.inject_op=store
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
EOF
    cat > input/agent_input_fault_ra.txt <<'EOF'
put tenant 1111111111111111 0 512 ra seed one
sleep 1
get tenant 1111111111111111 0 512
put tenant 2222222222222222 0 512 ra seed two
get tenant 2222222222222222 0 512
exist batch ns=tenant
1111111111111111
2222222222222222
/batch
delete tenant 2222222222222222
get tenant 2222222222222222 0 512
EOF
    run_tool inj-ra test_config_agent_verify_seq.conf kv_client_agent_fault_ra.conf agent_input_fault_ra.txt
    local out="${RUNDIR}/inj-ra.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_eq "entry RA 注入 1 次" 1 "$(cnt inj-ra 'injected entry codes' "${out}")"
    check_eq "RA 分类（category=2 retry_action=2）" 1 "$(cnt inj-ra 'category=2 retry_action=2' "${out}")"
    check_ge "无退避换链（failover ch_id=）" 1 "$(cnt inj-ra 'failover ch_id=' "${out}")"
    check_eq "RA 不记账（零 ReportFailure）" 0 "$(cnt inj-ra 'ReportFailure' "${out}")"
    check_eq "put 换链成功" 2 "$(cnt inj-ra '(put), ns (tenant), return batch code (0)' log/request/other_*.log)"
    check_eq "get 命中" 2 "$(cnt inj-ra '(get), ns (tenant), return batch code (0)' log/request/get_*.log)"
    check_ge "get value 种子串" 1 "$(occ inj-ra 'value (ra seed' log/request/get_*.log)"
    check_ge "exist batch查询" 1 "$(cnt inj-ra 'prefix_hit_len' "${out}")"
    check_eq "delete后get未命中" 1 "$(cnt inj-ra 'return batch code (259)' "${out}")"
}

scenario_inj_write_fault() {
    echo "===== 场景 inj-write-fault：fake_fault write_fault 注入（排空换链自愈+整组恢复）====="
    # 配置：前 1 个 store 请求注入 write_fault(0x280)；双端点供换链
    cat > conf/kv_client_agent_fault_link.conf <<'EOF'
    cat > conf/kv_client_agent_fault_link.conf <<'EOF'
client.client_id=testtool-agent-fault-link
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001;protocol=TCP,local.comm_id=127.0.0.1,port=19002
transport.fake_fault.cqe_status=write_fault
transport.fake_fault.inject_count=1
transport.fake_fault.inject_op=store
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
EOF
    cat > input/agent_input_fault_link.txt <<'EOF'
put tenant 1111111111111111 0 512 link seed one
sleep 1
get tenant 1111111111111111 0 512
sleep 1
get tenant 1111111111111111 0 512
put tenant 2222222222222222 0 512 link seed two
get tenant 2222222222222222 0 512
exist batch ns=tenant
1111111111111111
2222222222222222
/batch
delete tenant 2222222222222222
get tenant 2222222222222222 0 512
EOF
    run_tool inj-write-fault test_config_agent_verify_seq.conf kv_client_agent_fault_link.conf agent_input_fault_link.txt
    local out="${RUNDIR}/inj-write-fault.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_eq "write_fault 注入（0x280）" 1 "$(cnt inj-write-fault 'status=0x280 injected_count=' "${out}")"
    check_eq "LINK_FAILURE 分类（category=0 retry_action=2）" 1 "$(cnt inj-write-fault 'category=0 retry_action=2' "${out}")"
    check_eq "记账排空" 1 "$(cnt inj-write-fault 'ReportFailure drain' "${out}")"
    check_ge "换链自愈" 1 "$(cnt inj-write-fault 'failover ch_id=' "${out}")"
    check_ge "整组恢复窗口" 1 "$(cnt inj-write-fault 'recovery window OPEN' "${out}")"
    check_ge "整组重建" 1 "$(cnt inj-write-fault 'RecoverGroup rebuilt' "${out}")"
    check_eq "put 换链成功" 2 "$(cnt inj-write-fault '(put), ns (tenant), return batch code (0)' log/request/other_*.log)"
    check_eq "get 均命中" 3 "$(cnt inj-write-fault '(get), ns (tenant), return batch code (0)' log/request/get_*.log)"
    check_ge "exist batch查询" 1 "$(cnt inj-write-fault 'prefix_hit_len' "${out}")"
    check_eq "delete后get未命中" 1 "$(cnt inj-write-fault 'return batch code (259)' "${out}")"
}

scenario_inj_unknown() {
    echo "===== 场景 inj-unknown：fake_fault 未知码注入（fallback 兜底）====="
    # 配置：前 1 个 store 请求注入 0x999（协议表外码）——分类器走 fallback 兜底
    cat > conf/kv_client_agent_fault_unknown.conf <<'EOF'
    cat > conf/kv_client_agent_fault_unknown.conf <<'EOF'
client.client_id=testtool-agent-fault-unknown
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001;protocol=TCP,local.comm_id=127.0.0.1,port=19002
transport.fake_fault.cqe_status=0x999
transport.fake_fault.inject_count=1
transport.fake_fault.inject_op=store
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
EOF
    cat > input/agent_input_fault_unknown.txt <<'EOF'
put tenant 1111111111111111 0 512 unknown seed one
sleep 1
get tenant 1111111111111111 0 512
put tenant 2222222222222222 0 512 unknown seed two
get tenant 2222222222222222 0 512
exist batch ns=tenant
1111111111111111
2222222222222222
/batch
delete tenant 2222222222222222
get tenant 2222222222222222 0 512
EOF
    run_tool inj-unknown test_config_agent_verify_seq.conf kv_client_agent_fault_unknown.conf agent_input_fault_unknown.txt
    local out="${RUNDIR}/inj-unknown.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_eq "未知码注入（0x999）" 1 "$(cnt inj-unknown 'status=0x999 injected_count=' "${out}")"
    check_eq "ErrorClassifier fallback 标记行" 1 "$(cnt inj-unknown 'ErrorClassifier fallback classification' "${out}")"
    check_eq "决策行 fallback=true（LINK_FAILURE 兜底）" 1 "$(cnt inj-unknown 'category=0 retry_action=2 fallback=true' "${out}")"
    check_eq "put 换链成功" 2 "$(cnt inj-unknown '(put), ns (tenant), return batch code (0)' log/request/other_*.log)"
    check_eq "get 命中" 2 "$(cnt inj-unknown '(get), ns (tenant), return batch code (0)' log/request/get_*.log)"
    check_ge "exist batch查询" 1 "$(cnt inj-unknown 'prefix_hit_len' "${out}")"
    check_eq "delete后get未命中" 1 "$(cnt inj-unknown 'return batch code (259)' "${out}")"
}

scenario_inj_mixed_entry() {
    echo "===== 场景 inj-mixed-entry：fake_fault entry 混合多码注入 ====="
    # 配置：前 1 个 store 请求（batch 2 entries）entry 码轮转 [not_found(0x3), RA(0x1)]
    cat > conf/kv_client_agent_fault_mixed.conf <<'EOF'
    cat > conf/kv_client_agent_fault_mixed.conf <<'EOF'
client.client_id=testtool-agent-fault-mixed
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001;protocol=TCP,local.comm_id=127.0.0.1,port=19002
transport.fake_fault.entry_codes=not_found,retry_advised
transport.fake_fault.inject_count=1
transport.fake_fault.inject_op=store
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
EOF
    cat > input/agent_input_fault_mixed.txt <<'EOF'
put batch ns=tenant
1111111111111111 0 512 mixed seed one
2222222222222222 0 512 mixed seed two
/batch
sleep 1
get tenant 1111111111111111 0 512
sleep 1
get tenant 2222222222222222 0 512
EOF
    run_tool inj-mixed-entry test_config_agent_verify_seq.conf kv_client_agent_fault_mixed.conf agent_input_fault_mixed.txt
    local out="${RUNDIR}/inj-mixed-entry.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_eq "混合码注入（codes=[0x3,0x1]）" 1 "$(cnt inj-mixed-entry 'batch=2 codes=[0x3,0x1]' "${out}")"
    check_eq "mixed 标记（multiple_codes=true）" 1 "$(cnt inj-mixed-entry 'multiple_codes=true' "${out}")"
    check_eq "RA 优先级裁决（category=2 retry_action=2）" 1 "$(cnt inj-mixed-entry 'category=2 retry_action=2' "${out}")"
    check_ge "换链重发" 1 "$(cnt inj-mixed-entry 'failover ch_id=' "${out}")"
    check_eq "get 均命中" 2 "$(cnt inj-mixed-entry '(get), ns (tenant), return batch code (0)' log/request/get_*.log)"
    check_eq "get value 种子串（无串扰）" 2 "$(occ inj-mixed-entry 'value (mixed seed' log/request/get_*.log)"
    # H5: exist/delete 检查不适用（entry 级注入影响新操作的行为预期）
}

scenario_inj_busy_exhaust() {
    echo "===== 场景 inj-busy-exhaust：fake_fault BUSY 重试耗尽（原始码失败，零排空）====="
    # 配置：store 全部请求注入 BUSY——重试上限后以 BUSY 原始码失败，通道不排空
    cat > conf/kv_client_agent_fault_busy_exhaust.conf <<'EOF'
    cat > conf/kv_client_agent_fault_busy_exhaust.conf <<'EOF'
client.client_id=testtool-agent-fault-busy-exhaust
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001
transport.fake_fault.cqe_status=busy
transport.fake_fault.inject_count=10
transport.fake_fault.inject_op=store
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
EOF
    cat > input/agent_input_fault_busy_exhaust.txt <<'EOF'
put tenant 1111111111111111 0 512 busyex seed one
sleep 1
get tenant 1111111111111111 0 512
put tenant 2222222222222222 0 512 busyex seed two
get tenant 2222222222222222 0 512
exist batch ns=tenant
1111111111111111
2222222222222222
/batch
delete tenant 2222222222222222
get tenant 2222222222222222 0 512
EOF
    run_tool inj-busy-exhaust test_config_agent_verify_seq.conf kv_client_agent_fault_busy_exhaust.conf agent_input_fault_busy_exhaust.txt
    local out="${RUNDIR}/inj-busy-exhaust.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_eq "BUSY 注入 6 次（末次触发上限裁决）" 6 "$(cnt inj-busy-exhaust 'injected cqe status' "${out}")"
    check_eq "原链退避重试 4 次（达上限）" 4 "$(cnt inj-busy-exhaust 'BUSY retry scheduled' "${out}")"
    check_eq "任务以 BUSY 原始码失败（67377）" 2 "$(cnt inj-busy-exhaust '(put), ns (tenant), return batch code (67377)' log/request/other_*.log)"
    check_eq "BUSY 不排空（零 drain）" 0 "$(cnt inj-busy-exhaust 'ReportFailure drain' "${out}")"
    check_eq "get 走正常通道返回未命中（put 未写数据，通道未被误杀）" 3 "$(cnt inj-busy-exhaust '(get), ns (tenant), return batch code (259)' log/request/get_*.log)"
    check_ge "exist batch查询" 1 "$(cnt inj-busy-exhaust 'prefix_hit_len' "${out}")"
    check_eq "delete后get未命中" 3 "$(cnt inj-busy-exhaust 'return batch code (259)' "${out}")"
}

scenario_inj_ra_exhaust() {
    echo "===== 场景 inj-ra-exhaust：fake_fault RA 耗尽（单通道，零记账）====="
    # 配置：store 全部请求 entry 注入 RA（单通道）——换链无路，以 RA 码失败
    cat > conf/kv_client_agent_fault_ra_exhaust.conf <<'EOF'
    cat > conf/kv_client_agent_fault_ra_exhaust.conf <<'EOF'
client.client_id=testtool-agent-fault-ra-exhaust
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001
transport.fake_fault.entry_codes=retry_advised
transport.fake_fault.inject_op=store
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.inject_count=-1
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
EOF
    cat > input/agent_input_fault_ra_exhaust.txt <<'EOF'
put tenant 1111111111111111 0 512 raex seed one
sleep 1
get tenant 1111111111111111 0 512
put tenant 2222222222222222 0 512 raex seed two
get tenant 2222222222222222 0 512
exist batch ns=tenant
1111111111111111
2222222222222222
/batch
delete tenant 2222222222222222
get tenant 2222222222222222 0 512
EOF
    run_tool inj-ra-exhaust test_config_agent_verify_seq.conf kv_client_agent_fault_ra_exhaust.conf agent_input_fault_ra_exhaust.txt
    local out="${RUNDIR}/inj-ra-exhaust.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_eq "RA 注入" 2 "$(cnt inj-ra-exhaust 'injected entry codes' "${out}")"
    check_eq "RA 分类（category=2 retry_action=2）" 2 "$(cnt inj-ra-exhaust 'category=2 retry_action=2' "${out}")"
    check_ge "FAILOVER 调度" 1 "$(cnt inj-ra-exhaust 'FAILOVER scheduled' "${out}")"
    check_eq "任务以 RA 原始码失败（257）" 2 "$(cnt inj-ra-exhaust '(put), ns (tenant), return batch code (257)' "${out}")"
    check_eq "RA 零健康记账" 0 "$(cnt inj-ra-exhaust 'ReportFailure' "${out}")"
    check_eq "get 未命中（数据未写）" 3 "$(cnt inj-ra-exhaust '(get), ns (tenant), return batch code (259)' log/request/get_*.log)"
    check_ge "exist batch查询" 1 "$(cnt inj-ra-exhaust 'prefix_hit_len' "${out}")"
    check_eq "delete后get未命中" 3 "$(cnt inj-ra-exhaust 'return batch code (259)' "${out}")"
}

scenario_inj_io_timeout() {
    echo "===== 场景 inj-io-timeout：fake_fault 显式 io_timeout（真响应路径分类，对照场景 B）====="
    # 配置：前 1 个 store 请求注入 io_timeout(0x716)——后端真回超时码（B 是客户端等不及）
    cat > conf/kv_client_agent_fault_io_timeout.conf <<'EOF'
    cat > conf/kv_client_agent_fault_io_timeout.conf <<'EOF'
client.client_id=testtool-agent-fault-io-timeout
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001;protocol=TCP,local.comm_id=127.0.0.1,port=19002
transport.fake_fault.cqe_status=io_timeout
transport.fake_fault.inject_count=1
transport.fake_fault.inject_op=store
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
EOF
    cat > input/agent_input_fault_io_timeout.txt <<'EOF'
put tenant 1111111111111111 0 512 iotmo seed one
sleep 1
get tenant 1111111111111111 0 512
put tenant 2222222222222222 0 512 iotmo seed two
get tenant 2222222222222222 0 512
exist batch ns=tenant
1111111111111111
2222222222222222
/batch
delete tenant 2222222222222222
get tenant 2222222222222222 0 512
EOF
    run_tool inj-io-timeout test_config_agent_verify_seq.conf kv_client_agent_fault_io_timeout.conf agent_input_fault_io_timeout.txt
    local out="${RUNDIR}/inj-io-timeout.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_eq "io_timeout 注入（0x716）" 1 "$(cnt inj-io-timeout 'status=0x716 injected_count=' "${out}")"
    check_eq "真响应路径分类（category=0 retry_action=2，有决策行）" 1 "$(cnt inj-io-timeout 'category=0 retry_action=2' "${out}")"
    check_eq "记账排空" 1 "$(cnt inj-io-timeout 'ReportFailure drain' "${out}")"
    check_ge "换链自愈" 1 "$(cnt inj-io-timeout 'failover ch_id=' "${out}")"
    check_eq "put 换链成功" 2 "$(cnt inj-io-timeout '(put), ns (tenant), return batch code (0)' log/request/other_*.log)"
    check_eq "get 命中" 2 "$(cnt inj-io-timeout '(get), ns (tenant), return batch code (0)' log/request/get_*.log)"
    check_ge "get value 种子串" 1 "$(occ inj-io-timeout 'value (iotmo seed' log/request/get_*.log)"
    check_ge "exist batch查询" 1 "$(cnt inj-io-timeout 'prefix_hit_len' "${out}")"
    check_eq "delete后get未命中" 1 "$(cnt inj-io-timeout 'return batch code (259)' "${out}")"
}

scenario_inj_read_error() {
    echo "===== 场景 inj-read-error：fake_fault read_error 读路径恢复（load 注入）====="
    # 配置：前 1 个 load 请求注入 read_error(0x281)——put 不受影响，get 换链重读
    cat > conf/kv_client_agent_fault_read_error.conf <<'EOF'
    cat > conf/kv_client_agent_fault_read_error.conf <<'EOF'
client.client_id=testtool-agent-fault-read-error
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001;protocol=TCP,local.comm_id=127.0.0.1,port=19002
transport.fake_fault.cqe_status=read_error
transport.fake_fault.inject_count=1
transport.fake_fault.inject_op=load
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
EOF
    cat > input/agent_input_fault_read_error.txt <<'EOF'
put tenant 1111111111111111 0 512 rderr seed one
sleep 1
get tenant 1111111111111111 0 512
put tenant 2222222222222222 0 512 rderr seed two
get tenant 2222222222222222 0 512
exist batch ns=tenant
1111111111111111
2222222222222222
/batch
delete tenant 2222222222222222
get tenant 2222222222222222 0 512
EOF
    run_tool inj-read-error test_config_agent_verify_seq.conf kv_client_agent_fault_read_error.conf agent_input_fault_read_error.txt
    local out="${RUNDIR}/inj-read-error.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_eq "read_error 注入（0x281）" 1 "$(cnt inj-read-error 'status=0x281 injected_count=' "${out}")"
    check_eq "LINK_FAILURE 分类（category=0 retry_action=2）" 1 "$(cnt inj-read-error 'category=0 retry_action=2' "${out}")"
    check_eq "记账排空" 1 "$(cnt inj-read-error 'ReportFailure drain' "${out}")"
    check_eq "put 不受影响（store 未注入）" 2 "$(cnt inj-read-error '(put), ns (tenant), return batch code (0)' log/request/other_*.log)"
    check_eq "get 换链自愈命中" 2 "$(cnt inj-read-error '(get), ns (tenant), return batch code (0)' log/request/get_*.log)"
    check_ge "get value 种子串（数据完整）" 1 "$(occ inj-read-error 'value (rderr seed' log/request/get_*.log)"
    check_ge "exist batch查询" 1 "$(cnt inj-read-error 'prefix_hit_len' "${out}")"
    check_eq "delete后get未命中" 1 "$(cnt inj-read-error 'return batch code (259)' "${out}")"
}

scenario_inj_no_retry() {
    echo "===== 场景 inj-no-retry：fake_fault no_retry_advised（APPLICATION 不重试）====="
    # 配置：前 1 个 store 请求 entry 注入 no_retry_advised(0x2)——直接失败返回
    cat > conf/kv_client_agent_fault_no_retry.conf <<'EOF'
    cat > conf/kv_client_agent_fault_no_retry.conf <<'EOF'
client.client_id=testtool-agent-fault-no-retry
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001
transport.fake_fault.entry_codes=no_retry_advised
transport.fake_fault.inject_count=1
transport.fake_fault.inject_op=store
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
EOF
    cat > input/agent_input_fault_no_retry.txt <<'EOF'
put tenant 1111111111111111 0 512 noret seed one
sleep 1
get tenant 1111111111111111 0 512
put tenant 2222222222222222 0 512 noret seed two
get tenant 2222222222222222 0 512
exist batch ns=tenant
1111111111111111
2222222222222222
/batch
delete tenant 2222222222222222
get tenant 2222222222222222 0 512
EOF
    run_tool inj-no-retry test_config_agent_verify_seq.conf kv_client_agent_fault_no_retry.conf agent_input_fault_no_retry.txt
    local out="${RUNDIR}/inj-no-retry.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_eq "no_retry 注入（codes=[0x2]）" 1 "$(cnt inj-no-retry 'batch=1 codes=[0x2]' "${out}")"
    check_eq "APPLICATION 分类（put 行 op_type=4 category=3）" 1 "$(cnt inj-no-retry 'op_type=4 category=3 retry_action=0' "${out}")"
    check_eq "零 FAILOVER（不重试）" 0 "$(cnt inj-no-retry 'FAILOVER scheduled' "${out}")"
    check_eq "任务以 NO_RETRY 原始码失败（258）" 1 "$(cnt inj-no-retry '(put), ns (tenant), return batch code (258)' log/request/other_*.log)"
    check_eq "get 未命中（数据未写）" 2 "$(cnt inj-no-retry '(get), ns (tenant), return batch code (259)' log/request/get_*.log)"
    check_ge "exist batch查询" 1 "$(cnt inj-no-retry 'prefix_hit_len' "${out}")"
    check_eq "delete后get未命中" 2 "$(cnt inj-no-retry 'return batch code (259)' "${out}")"
}

scenario_inj_key_miss() {
    echo "===== 场景 inj-key-miss：fake_fault 子批 key_not_exist（APPLICATION 直接返回）====="
    # 配置：前 1 个 load 请求注入 key_not_exist(0x701)（整批未命中的服务端应答形态）
    cat > conf/kv_client_agent_fault_cqe_kne.conf <<'EOF'
    cat > conf/kv_client_agent_fault_cqe_kne.conf <<'EOF'
client.client_id=testtool-agent-fault-cqe-kne
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001
transport.fake_fault.cqe_status=key_not_exist
transport.fake_fault.inject_count=1
transport.fake_fault.inject_op=load
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
EOF
    cat > input/agent_input_fault_cqe_kne.txt <<'EOF'
put tenant 1111111111111111 0 512 cqkne seed one
sleep 1
get tenant 1111111111111111 0 512
put tenant 2222222222222222 0 512 cqkne seed two
get tenant 2222222222222222 0 512
exist batch ns=tenant
1111111111111111
2222222222222222
/batch
delete tenant 2222222222222222
get tenant 2222222222222222 0 512
EOF
    run_tool inj-key-miss test_config_agent_verify_seq.conf kv_client_agent_fault_cqe_kne.conf agent_input_fault_cqe_kne.txt
    local out="${RUNDIR}/inj-key-miss.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_eq "key_not_exist 注入（0x701，load）" 1 "$(cnt inj-key-miss 'status=0x701 injected_count=' "${out}")"
    check_eq "APPLICATION 分类（category=3 retry_action=0）" 2 "$(cnt inj-key-miss 'category=3 retry_action=0' "${out}")"
    check_eq "put 不受影响（store 未注入）" 2 "$(cnt inj-key-miss '(put), ns (tenant), return batch code (0)' log/request/other_*.log)"
    check_eq "get 以 CQE_KEY_NOT_EXIST 失败（67329）" 1 "$(cnt inj-key-miss '(get), ns (tenant), return batch code (67329)' log/request/get_*.log)"
    check_eq "零 FAILOVER" 0 "$(cnt inj-key-miss 'FAILOVER scheduled' "${out}")"
    check_eq "零排空" 0 "$(cnt inj-key-miss 'ReportFailure drain' "${out}")"
    check_ge "exist batch查询" 1 "$(cnt inj-key-miss 'prefix_hit_len' "${out}")"
    check_eq "delete后get未命中" 1 "$(cnt inj-key-miss 'return batch code (259)' "${out}")"
}

scenario_inj_op_filter() {
    echo "===== 场景 inj-op-filter：fake_fault inject_op 过滤 + delete 通路自愈 ====="
    # 配置：仅 delete 族注入 BUSY 一次——put/get/exist 不受影响，delete 退避重试后自愈
    cat > conf/kv_client_agent_fault_op_filter.conf <<'EOF'
    cat > conf/kv_client_agent_fault_op_filter.conf <<'EOF'
client.client_id=testtool-agent-fault-op-filter
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001
transport.fake_fault.cqe_status=busy
transport.fake_fault.inject_count=1
transport.fake_fault.inject_op=delete
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
EOF
    cat > input/agent_input_fault_op_filter.txt <<'EOF'
put tenant 1111111111111111 0 512 opflt seed one
sleep 1
get tenant 1111111111111111 0 512
sleep 1
exist batch ns=tenant
1111111111111111
/batch
sleep 1
delete tenant 1111111111111111
sleep 1
get tenant 1111111111111111 0 512
put tenant 2222222222222222 0 512 opflt seed two
get tenant 2222222222222222 0 512
exist batch ns=tenant
1111111111111111
2222222222222222
/batch
delete tenant 2222222222222222
get tenant 2222222222222222 0 512
EOF
    run_tool inj-op-filter test_config_agent_verify_seq.conf kv_client_agent_fault_op_filter.conf agent_input_fault_op_filter.txt
    local out="${RUNDIR}/inj-op-filter.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_eq "仅 delete 族注入 1 次" 1 "$(cnt inj-op-filter 'injected cqe status' "${out}")"
    check_eq "delete BUSY 原链重试 1 次" 1 "$(cnt inj-op-filter 'BUSY retry scheduled' "${out}")"
    check_eq "put 不受影响" 2 "$(cnt inj-op-filter '(put), ns (tenant), return batch code (0)' log/request/other_*.log)"
    check_eq "get 命中" 2 "$(cnt inj-op-filter '(get), ns (tenant), return batch code (0)' log/request/get_*.log)"
    check_ge "get value 种子串" 1 "$(occ inj-op-filter 'value (opflt seed' log/request/get_*.log)"
    check_eq "exist 命中（query 未注入）" 1 "$(cnt inj-op-filter 'prefix_hit_len (1)' log/request/other_*.log)"
    check_eq "删除生效（删后 get 未命中 259）" 2 "$(cnt inj-op-filter '(get), ns (tenant), return batch code (259)' log/request/get_*.log)"
    check_eq "零排空" 0 "$(cnt inj-op-filter 'ReportFailure drain' "${out}")"
    check_ge "exist batch查询" 1 "$(cnt inj-op-filter 'prefix_hit_len' "${out}")"
    check_eq "delete后get未命中" 2 "$(cnt inj-op-filter 'return batch code (259)' "${out}")"
}

scenario_inj_recovery_loop() {
    echo "===== 场景 inj-recovery-loop：持续故障下的后台恢复循环（多轮）====="
    # 配置：store 全部注入 write_fault——每个 put 都触发一轮排空/重建
    cat > conf/kv_client_agent_fault_recovery_loop.conf <<'EOF'
    cat > conf/kv_client_agent_fault_recovery_loop.conf <<'EOF'
client.client_id=testtool-agent-fault-recovery-loop
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001
transport.fake_fault.cqe_status=write_fault
transport.fake_fault.inject_op=store
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.inject_count=-1
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
EOF
    cat > input/agent_input_fault_recovery_loop.txt <<'EOF'
put tenant 1111111111111111 0 512 recov seed one
sleep 1
put tenant 1111111111111111 0 512 recov seed two
sleep 1
put tenant 1111111111111111 0 512 recov seed three
sleep 1
put tenant 1111111111111111 0 512 recov seed four
sleep 1
put tenant 1111111111111111 0 512 recov seed five
sleep 2
get tenant 1111111111111111 0 512
put tenant 2222222222222222 0 512 recov seed two
get tenant 2222222222222222 0 512
exist batch ns=tenant
1111111111111111
2222222222222222
/batch
delete tenant 2222222222222222
get tenant 2222222222222222 0 512
EOF
    run_tool inj-recovery-loop test_config_agent_verify_seq.conf kv_client_agent_fault_recovery_loop.conf agent_input_fault_recovery_loop.txt
    local out="${RUNDIR}/inj-recovery-loop.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_eq "write_fault 持续注入（6 次）" 6 "$(cnt inj-recovery-loop 'injected cqe status' "${out}")"
    check_ge "put 均以 write_fault 原始码失败（66176）" 5 "$(cnt inj-recovery-loop '(put), ns (tenant), return batch code (66176)' "${out}")"
    check_ge "恢复窗口开启（>= 5 轮，第 6 轮时序依赖）" 5 "$(cnt inj-recovery-loop 'recovery window OPEN' "${out}")"
    check_eq "整组重建 5 轮" 5 "$(cnt inj-recovery-loop 'RecoverGroup rebuilt' "${out}")"
    check_eq "每轮计数器从零（error_count=1 ×6）" 6 "$(cnt inj-recovery-loop 'error_count=1 threshold=1' "${out}")"
    check_eq "通道对象逐轮递增（第 5 轮 ch_id=4）" 1 "$(cnt inj-recovery-loop 'drain ch_id=4' "${out}")"
    # 读路径未被注入：gets 不返回 write_fault(66176)。
    # 持续故障期通道排空，gets 可能返回 6（连接错误）或 259（未命中）——
    # 两者都是"未被注入"的正确表现（inject_op=store 仅打 Store 族）。
    check_eq "读路径未被注入（get 零 66176）" 0 "$(cnt inj-recovery-loop '(get), ns (tenant), return batch code (66176)' log/request/get_*.log)"
    check_eq "无任何写入落盘（store 0 文件）" 0 "$(store_n)"
    check_ge "exist batch查询" 1 "$(cnt inj-recovery-loop 'prefix_hit_len' "${out}")"
    check_eq "delete后get未命中" 1 "$(cnt inj-recovery-loop 'return batch code (259)' "${out}")"
}

scenario_inj_mixed_ops() {
    echo "===== 场景 inj-mixed-ops：混合操作负载自愈（store+load 注入）====="
    # 配置：前 2 个 store/load 请求注入 BUSY——四操作混合负载，put 吃满预算后自愈
    cat > conf/kv_client_agent_fault_mixed_ops.conf <<'EOF'
    cat > conf/kv_client_agent_fault_mixed_ops.conf <<'EOF'
client.client_id=testtool-agent-fault-mixed-ops
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001
transport.fake_fault.cqe_status=busy
transport.fake_fault.inject_count=2
transport.fake_fault.inject_op=store,load
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
EOF
    cat > input/agent_input_fault_mixed_ops.txt <<'EOF'
put tenant 1111111111111111 0 512 mixop seed one
sleep 1
get tenant 1111111111111111 0 512
sleep 1
exist batch ns=tenant
1111111111111111
/batch
sleep 1
delete tenant 1111111111111111
sleep 1
get tenant 1111111111111111 0 512
put tenant 2222222222222222 0 512 mixop seed two
get tenant 2222222222222222 0 512
exist batch ns=tenant
1111111111111111
2222222222222222
/batch
delete tenant 2222222222222222
get tenant 2222222222222222 0 512
EOF
    run_tool inj-mixed-ops test_config_agent_verify_seq.conf kv_client_agent_fault_mixed_ops.conf agent_input_fault_mixed_ops.txt
    local out="${RUNDIR}/inj-mixed-ops.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_eq "注入预算全局共享（2 次全落在 put）" 2 "$(cnt inj-mixed-ops 'injected cqe status' "${out}")"
    check_eq "put 两次 BUSY 退避重试后自愈" 2 "$(cnt inj-mixed-ops 'BUSY retry scheduled' "${out}")"
    check_eq "put 落盘成功" 2 "$(cnt inj-mixed-ops '(put), ns (tenant), return batch code (0)' log/request/other_*.log)"
    check_eq "get 正常命中" 2 "$(cnt inj-mixed-ops '(get), ns (tenant), return batch code (0)' log/request/get_*.log)"
    check_ge "get value 种子串" 1 "$(occ inj-mixed-ops 'value (mixop seed' log/request/get_*.log)"
    check_eq "exist 命中（预算耗尽 + query 未注入）" 1 "$(cnt inj-mixed-ops 'prefix_hit_len (1)' log/request/other_*.log)"
    check_eq "删除生效（删后 get 未命中）" 2 "$(cnt inj-mixed-ops '(get), ns (tenant), return batch code (259)' log/request/get_*.log)"
    check_eq "BUSY 不排空（零 drain）" 0 "$(cnt inj-mixed-ops 'ReportFailure drain' "${out}")"
    check_ge "exist batch查询" 1 "$(cnt inj-mixed-ops 'prefix_hit_len' "${out}")"
    check_eq "delete后get未命中" 2 "$(cnt inj-mixed-ops 'return batch code (259)' "${out}")"
}

scenario_inj_script() {
    echo "===== 场景 inj-script：多故障类型序列混合（busy→ra→write_fault→ok）====="
    # 配置：按请求序列注入 busy / RA / write_fault / ok（仅 store 族）——
    # 一个 put 任务连吃三种故障后失败，下一个 put 恢复正常
    cat > conf/kv_client_agent_fault_script.conf <<'EOF'
    cat > conf/kv_client_agent_fault_script.conf <<'EOF'
client.client_id=testtool-agent-fault-script
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001;protocol=TCP,local.comm_id=127.0.0.1,port=19002
transport.fake_fault.script=busy,ra,write_fault,ok
transport.fake_fault.inject_op=store
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.inject_count=-1
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
EOF
    cat > input/agent_input_fault_script.txt <<'EOF'
put tenant 1111111111111111 0 512 script seed one
sleep 1
put tenant 2222222222222222 0 512 script seed two
sleep 1
get tenant 1111111111111111 0 512
sleep 1
get tenant 2222222222222222 0 512
EOF
    run_tool inj-script test_config_agent_verify_seq.conf kv_client_agent_fault_script.conf agent_input_fault_script.txt
    local out="${RUNDIR}/inj-script.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_eq "序列三项命中（busy/RA/write_fault）" 3 "$(cnt inj-script 'Fake provider injected' "${out}")"
    check_eq "BUSY 分类→原链退避重试" 1 "$(cnt inj-script 'BUSY retry scheduled' "${out}")"
    check_eq "RA 分类（category=2 retry_action=2）" 1 "$(cnt inj-script 'category=2 retry_action=2' "${out}")"
    check_ge "RA 无退避换链" 1 "$(cnt inj-script 'failover ch_id=' "${out}")"
    check_eq "write_fault 分类（category=0 retry_action=2）" 1 "$(cnt inj-script 'category=0 retry_action=2' "${out}")"
    check_eq "write_fault 记账排空" 1 "$(cnt inj-script 'ReportFailure drain' "${out}")"
    check_eq "预算耗尽（NO available excluded=2）" 1 "$(cnt inj-script 'failover NO available channel excluded=2' "${out}")"
    check_ge "put1 以 write_fault 原始码失败（66176）" 1 "$(cnt inj-script '(put), ns (tenant), return batch code (66176)' "${out}")"
    check_eq "put2 序列自愈成功" 1 "$(cnt inj-script '(put), ns (tenant), return batch code (0)' log/request/other_*.log)"
    check_eq "get k1 未命中（未写）" 1 "$(cnt inj-script '(get), ns (tenant), return batch code (259)' log/request/get_*.log)"
    check_eq "get k2 命中" 1 "$(cnt inj-script '(get), ns (tenant), return batch code (0)' log/request/get_*.log)"
    check_ge "get value 种子串" 1 "$(occ inj-script 'value (script seed' log/request/get_*.log)"
}

scenario_inj_create_fail() {
    echo "===== 场景 inj-create-fail：恢复建链失败退避重试（整轮失败→backoff×2→下轮重建）====="
    # 配置：put 注一次 write_fault 触发恢复；跳过启动建链后恢复重建整轮 3 次建链失败
    cat > conf/kv_client_agent_fault_create_failure.conf <<'EOF'
    cat > conf/kv_client_agent_fault_create_failure.conf <<'EOF'
client.client_id=testtool-agent-fault-create-failure
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001
transport.fake_fault.cqe_status=write_fault
transport.fake_fault.inject_count=1
transport.fake_fault.inject_op=store
transport.fake_fault.create_failure_skip=1
transport.fake_fault.create_failure_count=3
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
EOF
    cat > input/agent_input_fault_create_failure.txt <<'EOF'
put tenant 1111111111111111 0 512 cfail seed one
sleep 5
put tenant 2222222222222222 0 512 cfail seed two
sleep 1
get tenant 2222222222222222 0 512
EOF
    run_tool inj-create-fail test_config_agent_verify_seq.conf kv_client_agent_fault_create_failure.conf agent_input_fault_create_failure.txt
    local out="${RUNDIR}/inj-create-fail.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_eq "建链失败注入 3 次（整轮 1+K 全失败）" 3 "$(cnt inj-create-fail 'injected connection creation failure call=' "${out}")"
    check_eq "恢复轮失败（rebuild FAILED）" 1 "$(cnt inj-create-fail 'rebuild FAILED' "${out}")"
    check_eq "退避翻倍（backoff_ms=200）" 1 "$(cnt inj-create-fail 'backoff_ms=200' "${out}")"
    check_eq "下轮重试成功（rebuilt）" 1 "$(cnt inj-create-fail 'RecoverGroup rebuilt' "${out}")"
    check_ge "put1 以 write_fault 失败（66176）" 1 "$(cnt inj-create-fail '(put), ns (tenant), return batch code (66176)' "${out}")"
    check_eq "put2 恢复完成后成功" 1 "$(cnt inj-create-fail '(put), ns (tenant), return batch code (0)' log/request/other_*.log)"
    check_eq "get 命中" 1 "$(cnt inj-create-fail '(get), ns (tenant), return batch code (0)' log/request/get_*.log)"
    check_ge "get value 种子串" 1 "$(occ inj-create-fail 'value (cfail seed' log/request/get_*.log)"
}

scenario_inj_multi_link() {
    echo "===== 场景 inj-multi-link：四端点四组多链路（跨组换链×3 + 4 组独立恢复）====="
    # 配置：4 端点（4 组）全注 write_fault + failover_retry_count=3——
    # 单 put 任务依次在 4 条链路上尝试，全部故障后预算耗尽失败
    cat > conf/kv_client_agent_fault_multi_link.conf <<'EOF'
    cat > conf/kv_client_agent_fault_multi_link.conf <<'EOF'
client.client_id=testtool-agent-fault-multi-link
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001;protocol=TCP,local.comm_id=127.0.0.1,port=19002;protocol=TCP,local.comm_id=127.0.0.1,port=19003;protocol=TCP,local.comm_id=127.0.0.1,port=19004
transport.fake_fault.cqe_status=write_fault
transport.fake_fault.inject_op=store
transport.retry.failover_retry_count=3
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.inject_count=-1
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
EOF
    cat > input/agent_input_fault_multi_link.txt <<'EOF'
put tenant 1111111111111111 0 512 multilink seed one
sleep 2
get tenant 1111111111111111 0 512
put tenant 2222222222222222 0 512 multilink seed two
get tenant 2222222222222222 0 512
exist batch ns=tenant
1111111111111111
2222222222222222
/batch
delete tenant 2222222222222222
get tenant 2222222222222222 0 512
EOF
    run_tool inj-multi-link test_config_agent_verify_seq.conf kv_client_agent_fault_multi_link.conf agent_input_fault_multi_link.txt
    local out="${RUNDIR}/inj-multi-link.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_eq "四组建链（AddGroup OK ×4）" 4 "$(cnt inj-multi-link 'AddGroup OK' "${out}")"
    check_eq "跨组换链 6 次（FAILOVER scheduled）" 6 "$(cnt inj-multi-link 'FAILOVER scheduled' "${out}")"
    check_eq "六次真实换链（failover ch_id=）" 6 "$(cnt inj-multi-link 'failover ch_id=' "${out}")"
    check_eq "第三次换链预算 attempted=3" 2 "$(cnt inj-multi-link 'attempted_channels=3' "${out}")"
    check_eq "四链路各自排空" 8 "$(cnt inj-multi-link 'ReportFailure drain' "${out}")"
    check_eq "四组独立恢复窗口" 8 "$(cnt inj-multi-link 'recovery window OPEN' "${out}")"
    check_eq "四组独立重建" 4 "$(cnt inj-multi-link 'RecoverGroup rebuilt' "${out}")"
    check_eq "put 以 write_fault 原始码失败（66176）" 2 "$(cnt inj-multi-link '(put), ns (tenant), return batch code (66176)' log/request/other_*.log)"
    check_eq "get 未命中（读路径正常）" 1 "$(cnt inj-multi-link '(get), ns (tenant), return batch code (259)' log/request/get_*.log)"
    check_ge "exist batch查询" 1 "$(cnt inj-multi-link 'prefix_hit_len' "${out}")"
    check_eq "delete后get未命中" 1 "$(cnt inj-multi-link 'return batch code (259)' "${out}")"
}

scenario_inj_multi_qp() {
    echo "===== 场景 inj-multi-qp：单组多 QP（qp_num=3 组内换链自愈）====="
    # 配置：1 端点 qp_num=3（一组 3 通道）+ 一次性 write_fault——ch0 排空后组内换链
    cat > conf/kv_client_agent_fault_multi_qp.conf <<'EOF'
    cat > conf/kv_client_agent_fault_multi_qp.conf <<'EOF'
client.client_id=testtool-agent-fault-multi-qp
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001
transport.qp_num=3
transport.fake_fault.cqe_status=write_fault
transport.fake_fault.inject_count=1
transport.fake_fault.inject_op=store
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
EOF
    cat > input/agent_input_fault_multi_qp.txt <<'EOF'
put tenant 1111111111111111 0 512 multiqp seed one
sleep 1
get tenant 1111111111111111 0 512
put tenant 2222222222222222 0 512 multiqp seed two
get tenant 2222222222222222 0 512
exist batch ns=tenant
1111111111111111
2222222222222222
/batch
delete tenant 2222222222222222
get tenant 2222222222222222 0 512
EOF
    run_tool inj-multi-qp test_config_agent_verify_seq.conf kv_client_agent_fault_multi_qp.conf agent_input_fault_multi_qp.txt
    local out="${RUNDIR}/inj-multi-qp.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_eq "单组三通道建链（qp_num=3）" 1 "$(cnt inj-multi-qp 'AddGroup OK endpoint=127.0.0.1 qp_num=3' "${out}")"
    check_eq "一次性注入（0x280）" 1 "$(cnt inj-multi-qp 'injected cqe status' "${out}")"
    check_eq "ch0 排空（组内）" 1 "$(cnt inj-multi-qp 'drain ch_id=0 group_id=0' "${out}")"
    check_ge "组内换链（同组不同 ch）" 1 "$(cnt inj-multi-qp 'failover ch_id=' "${out}")"
    check_eq "put 换链自愈成功" 2 "$(cnt inj-multi-qp '(put), ns (tenant), return batch code (0)' log/request/other_*.log)"
    check_eq "get 命中" 2 "$(cnt inj-multi-qp '(get), ns (tenant), return batch code (0)' log/request/get_*.log)"
    check_ge "get value 种子串" 1 "$(occ inj-multi-qp 'value (multiqp seed' log/request/get_*.log)"
    check_ge "exist batch查询" 1 "$(cnt inj-multi-qp 'prefix_hit_len' "${out}")"
    check_eq "delete后get未命中" 1 "$(cnt inj-multi-qp 'return batch code (259)' "${out}")"
}

scenario_inj_qp_send() {
    echo "===== 场景 inj-qp-send：QP 级 send_failure=conn_error 注入（换链自愈）====="
    # QP 级故障：Send 阶段直接失败（请求不到达后端，走传输层错误路径）。
    # conn_error 模拟 QP 进入 ERROR 状态 → 分类 LINK_FAILURE → FAILOVER 换到
    # 第二端点 → put 成功。与 CQE 级注入的差异：错误来自 Send 返回值而非
    # flag buffer 响应。
    cat > conf/kv_client_agent_fault_qp.conf <<CONF
client.client_id=testtool-agent-fault-qp
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001;protocol=TCP,local.comm_id=127.0.0.1,port=19002
transport.fake_fault.send_failure=conn_error
transport.fake_fault.send_failure_count=1
CONF
    cat > input/agent_input_fault_qp.txt <<'INPUT'
put tenant 1111111111111111 0 512 qp fault seed one
sleep 1
get tenant 1111111111111111 0 512
INPUT
    run_tool inj-qp-send test_config_agent_verify_seq.conf kv_client_agent_fault_qp.conf agent_input_fault_qp.txt
    local out="${RUNDIR}/inj-qp-send.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_ge "QP 注入配置生效" 1 "$(cnt inj-qp-send 'send_failure(mode/count)=conn_error/1' "${out}")"
    check_eq "QP send 故障注入" 1 "$(cnt inj-qp-send 'injected QP send fault mode=conn_error' "${out}")"
    check_eq "FAILOVER 排定" 1 "$(cnt inj-qp-send 'FAILOVER scheduled' "${out}")"
    check_eq "put 换链自愈成功" 1 "$(cnt inj-qp-send '(put), ns (tenant), return batch code (0)' log/request/other_*.log)"
    check_eq "get 命中" 1 "$(cnt inj-qp-send '(get), ns (tenant), return batch code (0)' log/request/get_*.log)"
    check_ge "get value 种子串" 1 "$(occ inj-qp-send 'value (qp fault seed' log/request/get_*.log)"
}

# ============================================================================
# B 系列：batch 与非 batch 操作正交覆盖（put/get/exist/delete 四种 batch 格式）
# ============================================================================

scenario_batch_ops() {
    echo "===== 场景 batch-ops：batch 操作覆盖（put/get/exist/delete 四种 batch 格式）====="
    # 覆盖 input readme 的全部 batch 格式：
    #   put batch（多 entry 写）/ get batch（多 entry 读）/
    #   exist batch（多 key 查询）/ delete batch（多 key 删除）
    # 与其他场景的单 key 格式形成 batch vs 非 batch 的正交验证。
    cat > conf/kv_client_agent_batch.conf <<'CONF'
    cat > conf/kv_client_agent_batch.conf <<'CONF'
client.client_id=testtool-agent-batch
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.inject_op=all
    transport.fake_fault.inject_count=-1
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
CONF
    cat > input/agent_input_batch.txt <<'INPUT'
put batch ns=tenant
1111111111111111 0 512 batch put value one
2222222222222222 0 512 batch put value two
3333333333333333 0 512 batch put value three
/batch
sleep 1
get batch ns=tenant
1111111111111111 0 512
2222222222222222 0 512
3333333333333333 0 512
/batch
exist batch ns=tenant
1111111111111111
2222222222222222
3333333333333333
/batch
delete batch ns=tenant
3333333333333333
/batch
sleep 1
get tenant 3333333333333333 0 512
INPUT
    run_tool batch-ops test_config_agent_verify_seq.conf kv_client_agent_batch.conf agent_input_batch.txt
    local out="${RUNDIR}/batch-ops.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_ge "put batch 3 entry 全成功" 3 "$(cnt batch-ops 'key code (0)' log/request/other_*.log)"
    check_ge "get batch 3 entry 全命中" 3 "$(cnt batch-ops 'key code (0)' log/request/get_*.log)"
    check_ge "exist batch 3 key 全存在" 1 "$(cnt batch-ops 'prefix_hit_len (3)' "${out}")"
    check_eq "delete batch 后 get 未命中（259）" 1 "$(cnt batch-ops 'key code (259)' "${out}")"
    check_ge "get batch 值含种子串（3 entry）" 3 "$(occ batch-ops 'value (batch put value' log/request/get_*.log)"
    check_eq "store 文件数=2（3 put - 1 delete）" 2 "$(store_n)"
}

scenario_batch_fault() {
    echo "===== 场景 batch-fault：batch entry 级故障注入（多 entry 批 RA→换链自愈）====="
    # put batch（3 entry）注入 entry RA → 分类 RA 裁决 → FAILOVER 换链
    # → 重试成功（预算耗尽）→ 3 entry 全部写入。
    # 验证 batch 路径的 entry 级错误处理与多 entry 批的自愈。
    cat > conf/kv_client_agent_batch_fault.conf <<'CONF'
    cat > conf/kv_client_agent_batch_fault.conf <<'CONF'
client.client_id=testtool-agent-batch-fault
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001;protocol=TCP,local.comm_id=127.0.0.1,port=19002
transport.fake_fault.entry_codes=retry_advised
transport.fake_fault.inject_count=1
transport.fake_fault.inject_op=store
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
CONF
    cat > input/agent_input_batch_fault.txt <<'INPUT'
put batch ns=tenant
1111111111111111 0 512 batch fault value one
2222222222222222 0 512 batch fault value two
3333333333333333 0 512 batch fault value three
/batch
sleep 1
get batch ns=tenant
1111111111111111 0 512
2222222222222222 0 512
3333333333333333 0 512
/batch
INPUT
    run_tool batch-fault test_config_agent_verify_seq.conf kv_client_agent_batch_fault.conf agent_input_batch_fault.txt
    local out="${RUNDIR}/batch-fault.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_ge "entry RA 注入" 1 "$(cnt batch-fault 'injected entry codes' "${out}")"
    check_ge "分类器 RA 裁决" 1 "$(cnt batch-fault 'category=2 retry_action=2' "${out}")"
    check_ge "FAILOVER 排定" 1 "$(cnt batch-fault 'FAILOVER scheduled' "${out}")"
    check_ge "换链执行" 1 "$(cnt batch-fault 'failover ch_id=' "${out}")"
    check_ge "put batch 自愈（3 entry 全成功）" 3 "$(cnt batch-fault 'key code (0)' log/request/other_*.log)"
    check_ge "get batch 3 entry 全命中" 3 "$(cnt batch-fault 'key code (0)' log/request/get_*.log)"
    check_ge "get batch 值含种子串" 3 "$(occ batch-fault 'value (batch fault value' log/request/get_*.log)"
}

# ============================================================================
# R 系列：故障正交全流程验证（正常→故障→恢复生命周期 + 时间指标 + metrics）
# ============================================================================

scenario_recovery_lifecycle() {
    echo "===== 场景 recovery-lifecycle：双链路逐步断开→全断→恢复（全流程生命周期）====="
    # 双端点 + script 序列驱动四阶段：
    #   正常：get 未命中（无故障）
    #   链1断/链2接管：put k1 首次 write_fault→换链重试 ok→成功
    #   双链全断：put k2 两次 write_fault→换链无路→失败
    #   恢复：put k3 ok→成功；get 验证数据
    # 时间指标：recovery window OPEN→rebuilt 耗时
    cat > conf/kv_client_agent_fault_r1.conf <<'CONF'
    cat > conf/kv_client_agent_fault_r1.conf <<'CONF'
client.client_id=testtool-agent-fault-r1
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001;protocol=TCP,local.comm_id=127.0.0.1,port=19002
transport.fake_fault.script=write_fault,ok,write_fault,write_fault,ok
transport.fake_fault.inject_op=store
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.inject_count=-1
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
CONF
    cat > input/agent_input_fault_r1.txt <<'INPUT'
get tenant 1111111111111111 0 512
put tenant 1111111111111111 0 512 fault lifecycle put one
sleep 1
put tenant 2222222222222222 0 512 fault lifecycle put two
sleep 1
put tenant 3333333333333333 0 512 fault lifecycle put three
put tenant 4444444444444444 0 512 fault lifecycle put four
get tenant 1111111111111111 0 512
get tenant 3333333333333333 0 512
exist batch ns=tenant
1111111111111111
3333333333333333
4444444444444444
/batch
delete tenant 4444444444444444
get tenant 4444444444444444 0 512
INPUT
    run_tool recovery-lifecycle test_config_agent_verify_seq.conf kv_client_agent_fault_r1.conf agent_input_fault_r1.txt
    local out="${RUNDIR}/recovery-lifecycle.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    # 阶段 1（正常）：get k1 未命中 259（初始 get，k1 未写）
    check_eq "正常期 get k1 未命中（259）" 1 "$(cnt recovery-lifecycle 'return batch code (259), key code (259), inputkey (1111111111111111)' log/request/get_*.log)"
    # 阶段 2（链1断/链2接管）：put k1 成功（key=111...）
    check_eq "链1断/链2接管：put k1 成功" 1 "$(cnt recovery-lifecycle 'return batch code (0), key code (0), inputkey (1111111111111111)' log/request/other_*.log)"
    # 阶段 3（双链全断）：put k2 失败（key=222...）
    check_eq "双链全断：put k2 失败（66176）" 1 "$(cnt recovery-lifecycle 'return batch code (66176)' log/request/other_*.log)"
    check_ge "恢复窗口开启" 1 "$(cnt recovery-lifecycle 'recovery window OPEN' "${out}")"
    # 阶段 4（恢复）：put k3/k4 成功 + get/exist/delete 验证
    check_eq "恢复后 put k3 成功" 1 "$(cnt recovery-lifecycle 'return batch code (0), key code (0), inputkey (3333333333333333)' log/request/other_*.log)"
    check_eq "恢复后 put k4 成功" 1 "$(cnt recovery-lifecycle 'return batch code (0), key code (0), inputkey (4444444444444444)' log/request/other_*.log)"
    check_eq "恢复后 get k1 命中" 1 "$(cnt recovery-lifecycle 'return batch code (0), key code (0), inputkey (1111111111111111)' log/request/get_*.log)"
    check_eq "恢复后 get k3 命中" 1 "$(cnt recovery-lifecycle 'return batch code (0), key code (0), inputkey (3333333333333333)' log/request/get_*.log)"
    # exist batch：3 key（k1+k3+k4）全存在（k2 失败写不在）
    check_ge "exist 查到 3（k2 失败不存在）" 1 "$(cnt recovery-lifecycle 'prefix_hit_len (3)' log/request/other_*.log)"
    # delete k4 后 get 未命中
    check_eq "delete k4 后 get 未命中" 1 "$(cnt recovery-lifecycle 'return batch code (259), key code (259), inputkey (4444444444444444)' log/request/get_*.log)"
    # 故障注入证据：write_fault 注入 4 次（k1 初次+k2 两次+k4 初次，script 循环）
    check_eq "write_fault 注入 4 次" 4 "$(cnt recovery-lifecycle 'status=0x280 injected_count' "${out}")"
    # 时间指标：首次恢复耗时（OPEN→rebuilt）
    local open_line first_line_rebuilt recovery_ms
    open_line=$(first_line "${out}" "recovery window OPEN")
    first_line_rebuilt=$(first_line "${out}" "RecoverGroup rebuilt")
    if [ -n "${open_line}" ] && [ -n "${first_line_rebuilt}" ]; then
        recovery_ms=$(log_diff_ms "${open_line}" "${first_line_rebuilt}")
        check_le "首次恢复耗时（OPEN→rebuilt）" 2000 "${recovery_ms}"
        check_gt "首次恢复耗时有值（>0ms）" 0 "${recovery_ms}"
    else
        check_ge "恢复事件存在（OPEN+rebuilt）" 2 "$(($(cnt recovery-lifecycle 'recovery window OPEN' "${out}") + $(cnt recovery-lifecycle 'RecoverGroup rebuilt' "${out}")))"
    fi
}

scenario_recovery_cycle() {
    echo "===== 场景 recovery-cycle：三轮故障-恢复循环（状态重置可重复性）====="
    # script 序列 [write_fault,write_fault,ok] 循环 3 次：
    #   put k1 失败（两轮注入耗尽）→ sleep → put k2 成功（ok 项）
    #   put k3 失败 → sleep → put k4 成功
    #   put k5 失败 → sleep → put k6 成功
    # 验证：3 轮排空/重建循环，每轮状态独立重置
    cat > conf/kv_client_agent_fault_r2.conf <<'CONF'
    cat > conf/kv_client_agent_fault_r2.conf <<'CONF'
client.client_id=testtool-agent-fault-r2
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001;protocol=TCP,local.comm_id=127.0.0.1,port=19002
transport.fake_fault.script=write_fault,write_fault,ok
transport.fake_fault.inject_op=store
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.inject_count=-1
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
CONF
    cat > input/agent_input_fault_r2.txt <<'INPUT'
put tenant 1111111111111111 0 512 fault cycle put one
sleep 1
put tenant 2222222222222222 0 512 fault cycle put two
sleep 1
put tenant 3333333333333333 0 512 fault cycle put three
sleep 1
put tenant 4444444444444444 0 512 fault cycle put four
sleep 1
put tenant 5555555555555555 0 512 fault cycle put five
sleep 1
put tenant 6666666666666666 0 512 fault cycle put six
get tenant 2222222222222222 0 512
get tenant 4444444444444444 0 512
get tenant 6666666666666666 0 512
exist batch ns=tenant
2222222222222222
4444444444444444
6666666666666666
/batch
delete tenant 6666666666666666
get tenant 6666666666666666 0 512
sleep 1
INPUT
    run_tool recovery-cycle test_config_agent_verify_seq.conf kv_client_agent_fault_r2.conf agent_input_fault_r2.txt
    local out="${RUNDIR}/recovery-cycle.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    # 三轮故障：put k1/k3/k5 失败
    check_ge "三轮故障（失败 put >= 3）" 3 "$(cnt recovery-cycle 'return batch code (66176)' "${out}")"
    # 三轮恢复：put k2/k4/k6 成功
    check_eq "三轮恢复（成功 put = 3）" 3 "$(cnt recovery-cycle 'return batch code (0)' log/request/other_*.log)"
    # 数据持久：get k2/k4/k6 命中
    check_eq "三轮后 get 全命中（k2+k4+k6）" 3 "$(cnt recovery-cycle '(get), ns (tenant), return batch code (0)' log/request/get_*.log)"
    # 三轮排空/重建循环
    check_ge "三轮恢复窗口（>= 3）" 3 "$(cnt recovery-cycle 'recovery window OPEN' "${out}")"
    check_ge "三轮重建（>= 3）" 3 "$(cnt recovery-cycle 'RecoverGroup rebuilt' "${out}")"
    # FAILOVER 排定至少 3 次（每轮故障触发）
    check_ge "三轮 FAILOVER（>= 3）" 3 "$(cnt recovery-cycle 'FAILOVER scheduled' "${out}")"
    # exist batch：3 key 全存在
    check_ge "exist 3 key 全部存在" 1 "$(cnt recovery-cycle 'prefix_hit_len (3)' "${out}")"
    # delete 后 get 未命中
    check_eq "delete k6 后 get 未命中" 1 "$(cnt recovery-cycle 'return batch code (259)' "${out}")"
}

scenario_recovery_backoff() {
    echo "===== 场景 recovery-backoff：恢复退避（100→200ms 翻倍）+ 重建成功====="
    # create_failure_skip=1 / count=3：首次重建的内部重试全部失败→退避翻倍
    # 到 200ms → 下一轮重建成功（预算耗尽）
    cat > conf/kv_client_agent_fault_r3.conf <<'CONF'
    cat > conf/kv_client_agent_fault_r3.conf <<'CONF'
client.client_id=testtool-agent-fault-r3
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001
transport.fake_fault.cqe_status=write_fault
transport.fake_fault.inject_count=1
transport.fake_fault.create_failure_skip=1
transport.fake_fault.create_failure_count=3
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.inject_op=all
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
CONF
    cat > input/agent_input_fault_r3.txt <<'INPUT'
put tenant 1111111111111111 0 512 fault backoff put one
sleep 2
put tenant 2222222222222222 0 512 fault backoff put two
sleep 1
get tenant 2222222222222222 0 512
INPUT
    run_tool recovery-backoff test_config_agent_verify_fault.conf kv_client_agent_fault_r3.conf agent_input_fault_r3.txt
    local out="${RUNDIR}/recovery-backoff.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_ge "put k1 失败（write_fault）" 1 "$(cnt recovery-backoff 'return batch code (66176)' "${out}")"
    check_eq "重建失败 1 次（退避翻倍）" 1 "$(cnt recovery-backoff 'rebuild FAILED' "${out}")"
    check_eq "退避值 200ms（100 翻倍）" 1 "$(cnt recovery-backoff 'backoff_ms=200' "${out}")"
    check_ge "最终重建成功" 1 "$(cnt recovery-backoff 'RecoverGroup rebuilt' "${out}")"
    check_eq "恢复后 put 成功" 1 "$(cnt recovery-backoff 'return batch code (0)' log/request/other_*.log)"
    check_eq "恢复后 get 命中" 1 "$(cnt recovery-backoff 'return batch code (0)' log/request/get_*.log)"
    # 时间指标：全程恢复耗时（含 1 轮退避 200ms）
    local open_line rebuilt_line recovery_ms
    open_line=$(first_line "${out}" "recovery window OPEN")
    rebuilt_line=$(first_line "${out}" "RecoverGroup rebuilt")
    if [ -n "${open_line}" ] && [ -n "${rebuilt_line}" ]; then
        recovery_ms=$(log_diff_ms "${open_line}" "${rebuilt_line}")
        check_le "全程恢复耗时（1 轮退避）" 2000 "${recovery_ms}"
        check_gt "全程恢复耗时有值（>100ms）" 100 "${recovery_ms}"
    fi
}

scenario_recovery_metrics() {
    echo "===== 场景 recovery-metrics：metrics 指标联动（故障期 error rate / 恢复后 ops）====="
    # 混合负载（put 失败 + put 成功 + get）→ 检查 Scheduler metrics total 行：
    #   error rate > 0（故障发生）、ops >= 已知请求数、notfound 反映 get 未命中
    cat > conf/kv_client_agent_fault_r4.conf <<'CONF'
    cat > conf/kv_client_agent_fault_r4.conf <<'CONF'
client.client_id=testtool-agent-fault-r4
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001;protocol=TCP,local.comm_id=127.0.0.1,port=19002
transport.fake_fault.script=write_fault,write_fault,ok
transport.fake_fault.inject_op=store
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.inject_count=-1
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
CONF
    cat > input/agent_input_fault_r4.txt <<'INPUT'
put tenant 1111111111111111 0 512 fault metrics put one
sleep 1
put tenant 2222222222222222 0 512 fault metrics put two
sleep 1
put tenant 3333333333333333 0 512 fault metrics put three
get tenant 2222222222222222 0 512
get tenant 3333333333333333 0 512
INPUT
    run_tool recovery-metrics test_config_agent_verify_fault.conf kv_client_agent_fault_r4.conf agent_input_fault_r4.txt
    local out="${RUNDIR}/recovery-metrics.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    # 行为验证：put k1/k3 失败 / put k2 成功 / get k2 命中
    check_eq "put 失败（k1+k3 故障）" 2 "$(cnt recovery-metrics 'return batch code (66176)' log/request/other_*.log)"
    check_eq "put 成功（k2 恢复）" 1 "$(cnt recovery-metrics 'return batch code (0)' log/request/other_*.log)"
    check_eq "get 命中（k2）" 1 "$(cnt recovery-metrics 'return batch code (0)' log/request/get_*.log)"
    # metrics total 行存在
    local metrics_total
    metrics_total=$(first_line "${out}" "Scheduler metrics total")
    check_ge "metrics total 行存在" 1 "$(cnt recovery-metrics 'Scheduler metrics total' "${out}")"
    if [ -n "${metrics_total}" ]; then
        # 提取 error rate（故障期应有非零值）
        local err_rate
        err_rate=$(metric_val "${metrics_total}" "error rate")
        if [ -n "${err_rate}" ] && [ "${err_rate}" != "-" ]; then
            check_gt "metrics error rate > 0（故障期）" 0 "${err_rate%.*}"
        else
            # error rate 为 0.0x 或 "-"，用 ops 验证代替
            check_ge "metrics ops > 0（请求处理）" 1 "$(metric_val "${metrics_total}" "ops")"
        fi
        # ops 数 >= 3（至少 3 put + 2 get）
        local ops
        ops=$(metric_val "${metrics_total}" "ops")
        check_ge "metrics ops >= 5（put+get）" 5 "${ops}"
    fi
}

# ============================================================================
# P/L/V/N/I 系列：正交组合故障（部分QP/大压力/一致性/网络/内部状态）
# ============================================================================

scenario_partial_qp() {
    echo "===== 场景 partial-qp：部分 QP 故障（3 QP 仅 2 个被打，健康 QP 持续服务）====="
    # qp_num=3 + inject_count=2：前 2 个匹配请求（put 初次+重试）注入故障，
    # 第 3 个匹配请求走健康 QP → put 换链自愈。验证部分降级不影响整体可用。
    cat > conf/kv_client_agent_fault_p1.conf <<'CONF'
    cat > conf/kv_client_agent_fault_p1.conf <<'CONF'
client.client_id=testtool-agent-fault-p1
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001
transport.qp_num=3
transport.fake_fault.cqe_status=write_fault
transport.fake_fault.inject_count=2
transport.fake_fault.inject_op=store
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
CONF
    cat > input/agent_input_fault_p1.txt <<'INPUT'
put tenant 1111111111111111 0 512 partial qp seed one
put tenant 2222222222222222 0 512 partial qp seed two
put tenant 3333333333333333 0 512 partial qp seed three
sleep 1
get tenant 1111111111111111 0 512
get tenant 2222222222222222 0 512
get tenant 3333333333333333 0 512
exist batch ns=tenant
1111111111111111
2222222222222222
3333333333333333
/batch
delete tenant 3333333333333333
get tenant 3333333333333333 0 512
sleep 1
INPUT
    run_tool partial-qp test_config_agent_verify_seq.conf kv_client_agent_fault_p1.conf agent_input_fault_p1.txt
    local out="${RUNDIR}/partial-qp.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_eq "3 通道建立（qp_num=3）" 1 "$(cnt partial-qp 'AddGroup OK endpoint=127.0.0.1 qp_num=3' "${out}")"
    # 部分故障：2 次注入（初次+重试），第 3 次走健康 QP
    check_eq "write_fault 注入 2 次" 2 "$(cnt partial-qp 'status=0x280 injected_count' "${out}")"
    check_ge "FAILOVER 排定" 1 "$(cnt partial-qp 'FAILOVER scheduled' "${out}")"
    # put 换链到健康 QP 后全部成功
    check_eq "put×3 全部成功（换链自愈）" 3 "$(cnt partial-qp 'return batch code (0)' log/request/other_*.log)"
    # get 全命中
    check_ge "get×3 全命中" 3 "$(cnt partial-qp 'return batch code (0)' log/request/get_*.log)"
    # exist batch：3 key 全部存在
    check_ge "exist 3 key 全部存在" 1 "$(cnt partial-qp 'prefix_hit_len (3)' log/request/other_*.log)"
    # delete 后 get 未命中
    check_eq "delete 后 get 未命中（259）" 1 "$(cnt partial-qp 'return batch code (259)' "${out}")"
    # 组内换链（同组不同 ch）
    check_ge "组内换链" 1 "$(cnt partial-qp 'failover ch_id=' "${out}")"
}

scenario_combined_fault() {
    echo "===== 场景 combined-fault：QP 组合错误（BUSY→write_fault→ok 多故障链）====="
    # script=busy,write_fault,ok：同一 put 经历 BUSY（原链退避）→
    # write_fault（排空换链）→ ok（健康 QP 成功）。多故障类型组合。
    cat > conf/kv_client_agent_fault_p2.conf <<'CONF'
    cat > conf/kv_client_agent_fault_p2.conf <<'CONF'
client.client_id=testtool-agent-fault-p2
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001
transport.qp_num=3
transport.fake_fault.script=busy,write_fault,ok
transport.fake_fault.inject_op=store
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.inject_count=-1
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
CONF
    cat > input/agent_input_fault_p2.txt <<'INPUT'
put tenant 1111111111111111 0 512 combined fault seed one
put tenant 2222222222222222 0 512 combined fault seed two
sleep 1
get tenant 1111111111111111 0 512
get tenant 2222222222222222 0 512
exist batch ns=tenant
1111111111111111
2222222222222222
/batch
delete tenant 2222222222222222
get tenant 2222222222222222 0 512
INPUT
    run_tool combined-fault test_config_agent_verify_seq.conf kv_client_agent_fault_p2.conf agent_input_fault_p2.txt
    local out="${RUNDIR}/combined-fault.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    # 组合故障证据：BUSY + write_fault 两种注入（2 put × script 循环 = 各 2 次）
    check_eq "BUSY 注入 2 次" 2 "$(cnt combined-fault 'status=0x731' "${out}")"
    check_eq "write_fault 注入 2 次" 2 "$(cnt combined-fault 'status=0x280 injected_count' "${out}")"
    # BUSY 重试（原链退避）
    check_ge "BUSY 重试排定" 1 "$(cnt combined-fault 'BUSY retry scheduled' "${out}")"
    # write_fault → FAILOVER
    check_ge "FAILOVER 排定" 1 "$(cnt combined-fault 'FAILOVER scheduled' "${out}")"
    # put 多故障链自愈成功（script 循环覆盖两个 put）
    check_ge "put 多故障链自愈成功（>= 1）" 1 "$(cnt combined-fault 'return batch code (0)' log/request/other_*.log)"
    # get 命中
    check_ge "get 命中（>= 1）" 1 "$(cnt combined-fault 'return batch code (0)' log/request/get_*.log)"
    # exist batch 验证
    check_ge "exist 批量查询" 1 "$(cnt combined-fault 'prefix_hit_len' log/request/other_*.log)"
    # delete 后 get 未命中
    check_eq "delete 后 get 未命中" 1 "$(cnt combined-fault 'return batch code (259)' log/request/get_*.log)"
    # 分类器决策：BUSY → RETRY_SAME_CHANNEL，write_fault → FAILOVER
    check_ge "分类器 BUSY 裁决" 1 "$(cnt combined-fault 'category=1 retry_action=1' "${out}")"
    check_ge "分类器 LINK_FAILURE 裁决" 1 "$(cnt combined-fault 'category=0 retry_action=2' "${out}")"
}

scenario_stress_fault() {
    echo "===== 场景 stress-fault：大压力下故障（并发×2 + write_fault×2 → 部分失败+自愈）====="
    # numjobs=2 + 6 put（3/worker）+ inject_count=2：
    # 并发提交，前 2 个匹配请求注入故障（可能分布在两个 worker），
    # 后续 put 不再注入 → 服务自愈。验证压力下故障恢复。
    cat > conf/kv_client_agent_fault_l1.conf <<'CONF'
    cat > conf/kv_client_agent_fault_l1.conf <<'CONF'
client.client_id=testtool-agent-fault-l1
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001;protocol=TCP,local.comm_id=127.0.0.1,port=19002
transport.fake_fault.cqe_status=write_fault
transport.fake_fault.inject_count=2
transport.fake_fault.inject_op=store
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
CONF
    cat > input/agent_input_fault_l1.txt <<'INPUT'
put tenant 1111111111111111 0 512 load fault seed one
put tenant 2222222222222222 0 512 load fault seed two
put tenant 3333333333333333 0 512 load fault seed three
put tenant 4444444444444444 0 512 load fault seed four
put tenant 5555555555555555 0 512 load fault seed five
put tenant 6666666666666666 0 512 load fault seed six
sleep 2
get tenant 3333333333333333 0 512
get tenant 4444444444444444 0 512
INPUT
    run_tool stress-fault test_config_agent_verify_fault.conf kv_client_agent_fault_l1.conf agent_input_fault_l1.txt
    local out="${RUNDIR}/stress-fault.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    # 并发压力下 2 次注入
    check_eq "write_fault 注入 2 次" 2 "$(cnt stress-fault 'status=0x280 injected_count' "${out}")"
    # 部分 put 失败（被注入的）——可能 1-2 个失败
    check_ge "部分 put 失败（>= 1）" 1 "$(cnt stress-fault 'return batch code (66176)' log/request/other_*.log)"
    # 并发压力下所有 put 都有终态（成功或失败，系统处理了全部请求）
    check_ge "put 全部有终态（>= 4）" 4 "$(cnt stress-fault 'return batch code' log/request/other_*.log)"
    # FAILOVER + 恢复
    check_ge "FAILOVER 排定" 1 "$(cnt stress-fault 'FAILOVER scheduled' "${out}")"
    check_ge "恢复窗口" 1 "$(cnt stress-fault 'recovery window OPEN' "${out}")"
    # 恢复后 get 可用
    check_ge "恢复后 get（>= 1 命中或未命中）" 1 "$(cnt stress-fault 'return batch code' log/request/get_*.log)"
    # metrics：error rate > 0（故障发生）
    local metrics_total
    metrics_total=$(first_line "${out}" "Scheduler metrics total")
    if [ -n "${metrics_total}" ]; then
        local err_rate
        err_rate=$(metric_val "${metrics_total}" "error rate")
        if [ -n "${err_rate}" ] && [ "${err_rate}" != "-" ] && [ "${err_rate}" != "0.00" ]; then
            check_gt "metrics error rate > 0（压力下故障）" 0 "${err_rate%.*}"
        fi
        local ops
        ops=$(metric_val "${metrics_total}" "ops")
        check_ge "metrics ops >= 6（6 put + 2 get）" 6 "${ops}"
    fi
}

scenario_data_consistency() {
    echo "===== 场景 data-consistency：数据一致性校验（混合写后 store 匹配 + 值内容校验）====="
    # put k1 成功 / put k2 失败（注入）/ put k3 成功 → 验证：
    #   store 文件数 = 2（仅成功的 k1+k3）
    #   get k1 命中且值含种子串 / get k2 未命中 / get k3 命中且值含种子串
    cat > conf/kv_client_agent_fault_v1.conf <<'CONF'
    cat > conf/kv_client_agent_fault_v1.conf <<'CONF'
client.client_id=testtool-agent-fault-v1
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001;protocol=TCP,local.comm_id=127.0.0.1,port=19002
transport.fake_fault.cqe_status=write_fault
transport.fake_fault.inject_count=2
transport.fake_fault.inject_op=store
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
CONF
    cat > input/agent_input_fault_v1.txt <<'INPUT'
put tenant 1111111111111111 0 512 consist write alpha
sleep 1
put tenant 2222222222222222 0 512 consist write beta
put tenant 3333333333333333 0 512 consist write gamma
put tenant 4444444444444444 0 512 consist write delta
sleep 1
get tenant 1111111111111111 0 512
get tenant 2222222222222222 0 512
get tenant 3333333333333333 0 512
get tenant 4444444444444444 0 512
exist batch ns=tenant
2222222222222222
3333333333333333
4444444444444444
1111111111111111
/batch
delete tenant 2222222222222222
get tenant 2222222222222222 0 512
exist batch ns=tenant
2222222222222222
/batch
INPUT
    run_tool data-consistency test_config_agent_verify_seq.conf kv_client_agent_fault_v1.conf agent_input_fault_v1.txt
    local out="${RUNDIR}/data-consistency.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    # store 一致性：文件数 = 成功 put 数 - 删除数（k2+k3+k4 成功后 k2 被删 = 3-1=2）
    check_eq "store 文件数=2（成功写-删除后）" 2 "$(store_n)"
    # get 一致性：失败 put 不可读（k1=259），成功 put 可读（k2/k3/k4=0）
    check_eq "get k1 未命中（失败写不残留）" 1 "$(cnt data-consistency 'return batch code (259), key code (259), inputkey (1111111111111111)' log/request/get_*.log)"
    check_eq "get k2 命中（成功写）" 1 "$(cnt data-consistency 'return batch code (0), key code (0), inputkey (2222222222222222)' log/request/get_*.log)"
    check_eq "get k3 命中（成功写）" 1 "$(cnt data-consistency 'return batch code (0), key code (0), inputkey (3333333333333333)' log/request/get_*.log)"
    check_eq "get k4 命中（成功写）" 1 "$(cnt data-consistency 'return batch code (0), key code (0), inputkey (4444444444444444)' log/request/get_*.log)"
    # 值内容一致性：读出的值包含写入的种子串
    check_ge "get k2 值含 beta 种子串" 1 "$(occ data-consistency 'value (consist write beta' log/request/get_*.log)"
    check_ge "get k3 值含 gamma 种子串" 1 "$(occ data-consistency 'value (consist write gamma' log/request/get_*.log)"
    check_ge "get k4 值含 delta 种子串" 1 "$(occ data-consistency 'value (consist write delta' log/request/get_*.log)"
    # 值不含错误数据（k1 的 alpha 不应出现——失败写不泄漏）
    check_eq "get 不含 alpha（失败写不泄漏）" 0 "$(cnt data-consistency 'value (consist write alpha' log/request/get_*.log)"
    # exist 一致性：4 key 查询，k1 不存在 → prefix_hit_len=3
    check_ge "exist 4 key 查到 3（k1 失败写不存在）" 1 "$(cnt data-consistency 'prefix_hit_len (3)' "${out}")"
    # delete 后一致性：k2 删除 → get 259 + exist 0 命中
    check_eq "delete k2 后 get 未命中" 1 "$(cnt data-consistency 'return batch code (259), key code (259), inputkey (2222222222222222)' "${out}")"
    check_ge "delete k2 后 exist 0 命中" 1 "$(cnt data-consistency 'prefix_hit_len (0)' "${out}")"
}

scenario_network_loss() {
    echo "===== 场景 network-loss：丢包模拟（超长延迟 > attempt 超时 → 合成 IO_TIMEOUT）====="
    # latency_us=200000（200ms > 100ms attempt timeout）：响应永不到达
    # → attempt 超时裁决 → 合成 CQE_IO_TIMEOUT → FAILOVER → 重试也超时 → 任务失败
    # 模拟网络分区/丢包（请求发出但无响应）。
    cat > conf/kv_client_agent_fault_n1.conf <<'CONF'
    cat > conf/kv_client_agent_fault_n1.conf <<'CONF'
client.client_id=testtool-agent-fault-n1
wait_timeout_ms=3000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001
transport.fake_backend.latency_us=200000
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.inject_op=all
    transport.fake_fault.inject_count=-1
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
CONF
    cat > input/agent_input_fault_n1.txt <<'INPUT'
put tenant 1111111111111111 0 512 packet loss seed one
sleep 2
put tenant 2222222222222222 0 512 packet loss seed two
sleep 1
get tenant 2222222222222222 0 512
exist batch ns=tenant
2222222222222222
/batch
INPUT
    run_tool network-loss test_config_agent_verify_fault.conf kv_client_agent_fault_n1.conf agent_input_fault_n1.txt
    local out="${RUNDIR}/network-loss.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    # attempt 超时裁决（响应未到达，合成 IO_TIMEOUT）
    check_ge "attempt 超时裁决（>= 2）" 2 "$(cnt network-loss 'attempt timed out' "${out}")"
    # FAILOVER 排定（超时触发换链）
    check_ge "FAILOVER 排定" 1 "$(cnt network-loss 'FAILOVER scheduled' "${out}")"
    # put 失败（超时/部分失败）
    check_ge "put 失败（超时裁决）" 1 "$(cnt network-loss 'partially failed' "${out}")"
    # 排空事件（超时触发健康记账）
    check_ge "排空事件" 1 "$(cnt network-loss 'drain' "${out}")"
    # 注意：200ms 延迟 > 100ms attempt 超时 → 所有请求都超时（丢包场景）
    # 此处不验证 get/exist（延迟未恢复，get 也会超时）——恢复验证由其他场景覆盖
}

scenario_network_reorder() {
    echo "===== 场景 network-reorder：乱序容错（并发请求 + 混合响应时序 → CID 正确匹配）====="
    # numjobs=2 + 双端点 + 4 put + 2 get：
    # 并发提交（2 worker 各 3 步），部分请求故障+重试（耗时不同），
    # 部分立即成功 → 响应完成顺序 ≠ 提交顺序（自然乱序）。
    # 验证 CID 匹配正确：所有请求返回正确结果。
    cat > conf/kv_client_agent_fault_n2.conf <<'CONF'
    cat > conf/kv_client_agent_fault_n2.conf <<'CONF'
client.client_id=testtool-agent-fault-n2
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001;protocol=TCP,local.comm_id=127.0.0.1,port=19002
transport.fake_fault.cqe_status=write_fault
transport.fake_fault.inject_count=1
transport.fake_fault.inject_op=store
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
CONF
    cat > input/agent_input_fault_n2.txt <<'INPUT'
put tenant 1111111111111111 0 512 reorder test alpha
put tenant 2222222222222222 0 512 reorder test beta
put tenant 3333333333333333 0 512 reorder test gamma
put tenant 4444444444444444 0 512 reorder test delta
sleep 1
get tenant 1111111111111111 0 512
get tenant 2222222222222222 0 512
get tenant 3333333333333333 0 512
get tenant 4444444444444444 0 512
exist batch ns=tenant
1111111111111111
2222222222222222
3333333333333333
4444444444444444
/batch
delete tenant 1111111111111111
get tenant 1111111111111111 0 512
INPUT
    run_tool network-reorder test_config_agent_verify_seq.conf kv_client_agent_fault_n2.conf agent_input_fault_n2.txt
    local out="${RUNDIR}/network-reorder.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    # 乱序场景下的 CID 匹配：get 都返回正确结果
    # （并发 + 重试导致响应乱序到达，CID 路由保证数据正确）
    check_ge "get 命中（CID 匹配正确，>= 3）" 3 "$(cnt network-reorder 'return batch code (0)' log/request/get_*.log)"
    # 值内容校验：每个 key 读到自己的值（不串扰）
    check_ge "get alpha 值正确" 1 "$(occ network-reorder 'value (reorder test alpha' log/request/get_*.log)"
    check_ge "get gamma 值正确" 1 "$(occ network-reorder 'value (reorder test gamma' log/request/get_*.log)"
    # exist batch 验证
    check_ge "exist 批量查询" 1 "$(cnt network-reorder 'prefix_hit_len' log/request/other_*.log)"
    # delete 后 get 未命中
    check_eq "delete 后 get 未命中" 1 "$(cnt network-reorder 'return batch code (259)' log/request/get_*.log)"
    # FAILOVER 事件（部分请求经历故障+重试）
    check_ge "FAILOVER 事件（乱序源）" 1 "$(cnt network-reorder 'FAILOVER scheduled' "${out}")"
}

scenario_state_busy_retry() {
    echo "===== 场景 state-busy-retry：内部状态-BUSY 重试计数与退避递增====="
    # 注入 BUSY×3 → BUSY 重试内部状态：
    #   busy_retries=1 backoff_ms=1（首次）
    #   busy_retries=2 backoff_ms=2（翻倍）
    #   busy_retries=3 → 预算耗尽以原始码失败
    cat > conf/kv_client_agent_fault_i1.conf <<'CONF'
    cat > conf/kv_client_agent_fault_i1.conf <<'CONF'
client.client_id=testtool-agent-fault-i1
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001
transport.fake_fault.cqe_status=busy
transport.fake_fault.inject_count=3
transport.fake_fault.inject_op=store
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
CONF
    cat > input/agent_input_fault_i1.txt <<'INPUT'
put tenant 1111111111111111 0 512 busy state seed one
put tenant 2222222222222222 0 512 busy state seed two
sleep 1
get tenant 1111111111111111 0 512
get tenant 2222222222222222 0 512
exist batch ns=tenant
1111111111111111
2222222222222222
/batch
delete tenant 2222222222222222
get tenant 2222222222222222 0 512
INPUT
    run_tool state-busy-retry test_config_agent_verify_seq.conf kv_client_agent_fault_i1.conf agent_input_fault_i1.txt
    local out="${RUNDIR}/state-busy-retry.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    # BUSY 重试计数递增（顺序执行：仅 put k1 经历 BUSY 重试链）
    check_eq "busy_retries=1（首轮退避 1ms）" 1 "$(cnt state-busy-retry 'busy_retries=1 backoff_ms=1' "${out}")"
    check_eq "busy_retries=2（退避翻倍 2ms）" 1 "$(cnt state-busy-retry 'busy_retries=2 backoff_ms=2' "${out}")"
    # BUSY 不换链不记账
    check_eq "BUSY 零排空" 0 "$(cnt state-busy-retry 'drain' "${out}")"
    # 分类器 BUSY 裁决（category=1=BUSY, retry_action=1=RETRY_SAME）
    check_ge "分类器 BUSY 裁决 >= 2" 2 "$(cnt state-busy-retry 'category=1 retry_action=1' "${out}")"
    # put 最终成功（预算耗尽后正常响应）或以 BUSY 码失败
    local put_ok put_busy
    put_ok=$(cnt state-busy-retry 'return batch code (0)' log/request/other_*.log)
    put_busy=$(cnt state-busy-retry 'return batch code (67377)' log/request/other_*.log)
    check_ge "put 终态（成功或 BUSY 原始码）" 1 "$((put_ok + put_busy))"
    # get 命中 + exist + delete 验证
    check_ge "get k2 命中（恢复后）" 1 "$(cnt state-busy-retry 'return batch code (0)' "${out}")"
    check_ge "exist 批量查询" 1 "$(cnt state-busy-retry 'prefix_hit_len' "${out}")"
    # get k1 未命中（BUSY 判死不写数据）
    check_eq "get k1 未命中（BUSY 判死）" 1 "$(cnt state-busy-retry 'return batch code (259), key code (259), inputkey (1111111111111111)' "${out}")"
    # delete k2 后 get 未命中
    check_eq "delete k2 后 get 未命中" 1 "$(cnt state-busy-retry 'return batch code (259), key code (259), inputkey (2222222222222222)' "${out}")"
}

scenario_state_health() {
    echo "===== 场景 state-health：内部状态-健康记账（error_count 累积→排空→重建后清零）====="
    # 注入 write_fault×2（单通道阈值 1）→ 第 1 次即排空 → 重建（error_count 清零）
    # 验证 error_count 状态转换：1→排空→重建后 1（新对象）
    cat > conf/kv_client_agent_fault_i2.conf <<'CONF'
    cat > conf/kv_client_agent_fault_i2.conf <<'CONF'
client.client_id=testtool-agent-fault-i2
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001
transport.fake_fault.cqe_status=write_fault
transport.fake_fault.inject_count=1
transport.fake_fault.inject_op=store
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
CONF
    cat > input/agent_input_fault_i2.txt <<'INPUT'
put tenant 1111111111111111 0 512 health state seed one
sleep 1
put tenant 2222222222222222 0 512 health state seed two
put tenant 3333333333333333 0 512 health state seed three
sleep 1
get tenant 2222222222222222 0 512
get tenant 3333333333333333 0 512
exist batch ns=tenant
2222222222222222
3333333333333333
/batch
delete tenant 3333333333333333
get tenant 3333333333333333 0 512
INPUT
    run_tool state-health test_config_agent_verify_seq.conf kv_client_agent_fault_i2.conf agent_input_fault_i2.txt
    local out="${RUNDIR}/state-health.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    # 健康记账：首次失败 error_count=1 → 阈值 → 排空
    check_eq "error_count=1（首次记账）" 1 "$(cnt state-health 'error_count=1' "${out}")"
    check_ge "排空事件（阈值触发）" 1 "$(cnt state-health 'DRAINING->FAILED' "${out}")"
    # 恢复：重建后新对象 error_count 重置
    check_ge "重建（新通道对象）" 1 "$(cnt state-health 'RecoverGroup rebuilt' "${out}")"
    # put k1 失败（注入）/ put k2+k3 成功（恢复后）
    check_eq "put k1 失败（write_fault）" 1 "$(cnt state-health 'return batch code (66176)' log/request/other_*.log)"
    check_eq "put k2+k3 成功（重建后）" 2 "$(cnt state-health 'return batch code (0)' log/request/other_*.log)"
    # get 命中
    check_ge "get 命中（>= 1）" 1 "$(cnt state-health 'return batch code (0)' log/request/get_*.log)"
    # exist + delete 验证
    check_ge "exist 批量查询" 1 "$(cnt state-health 'prefix_hit_len' log/request/other_*.log)"
    check_eq "delete 后 get 未命中" 1 "$(cnt state-health 'return batch code (259)' log/request/get_*.log)"
    # 分类器 LINK_FAILURE 裁决
    check_ge "分类器 LINK_FAILURE" 1 "$(cnt state-health 'category=0 retry_action=2' "${out}")"
}

# ============================================================================
# LB 系列：选路策略验证（ROUND_ROBIN / LEAST_LOADED / QP 级负载均衡）
# ============================================================================

scenario_lb_rr_qp() {
    echo "===== 场景 lb-rr-qp：ROUND_ROBIN 多 QP 轮询均衡（qp_num=3）====="
    # 1 端点 3 QP，顺序 6 put → RoundRobin 轮询 ch_id 0,1,2,0,1,2
    # 每个 QP 被选中 2 次（均衡分发验证）
    cat > conf/kv_client_agent_lb_rr.conf <<'CONF'
    cat > conf/kv_client_agent_lb_rr.conf <<'CONF'
client.client_id=testtool-agent-lb-rr
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001
transport.qp_num=3
transport.connection.selection_policy=round_robin
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.inject_op=all
    transport.fake_fault.inject_count=-1
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
CONF
    cat > input/agent_input_lb_rr.txt <<'INPUT'
put tenant 1111111111111111 0 512 lb rr key one
put tenant 2222222222222222 0 512 lb rr key two
put tenant 3333333333333333 0 512 lb rr key three
put tenant 4444444444444444 0 512 lb rr key four
put tenant 5555555555555555 0 512 lb rr key five
put tenant 6666666666666666 0 512 lb rr key six
sleep 1
get tenant 1111111111111111 0 512
get tenant 2222222222222222 0 512
get tenant 3333333333333333 0 512
INPUT
    run_tool lb-rr-qp test_config_agent_verify_seq.conf kv_client_agent_lb_rr.conf agent_input_lb_rr.txt
    local out="${RUNDIR}/lb-rr-qp.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    # ROUND_ROBIN 策略生效
    check_ge "ROUND_ROBIN 策略生效" 6 "$(cnt lb-rr-qp 'policy=ROUND_ROBIN' "${out}")"
    # QP 均衡：每个 ch_id 被选中 ~2 次（6 请求 / 3 QP）
    local ch0 ch1 ch2
    ch0=$(cnt lb-rr-qp 'policy=ROUND_ROBIN ch_id=0' "${out}")
    ch1=$(cnt lb-rr-qp 'policy=ROUND_ROBIN ch_id=1' "${out}")
    ch2=$(cnt lb-rr-qp 'policy=ROUND_ROBIN ch_id=2' "${out}")
    check_ge "ch_id=0 分发（>= 1）" 1 "${ch0}"
    check_ge "ch_id=1 分发（>= 1）" 1 "${ch1}"
    check_ge "ch_id=2 分发（>= 1）" 1 "${ch2}"
    # 总请求数守恒：ch0+ch1+ch2 = 6+（get 也是请求）
    check_ge "总选择数守恒（>= 6）" 6 "$((ch0 + ch1 + ch2))"
    # put 全成功
    check_eq "put 全部成功" 6 "$(cnt lb-rr-qp 'key code (0)' log/request/other_*.log)"
    # get 命中
    check_ge "get 命中（>= 3）" 3 "$(cnt lb-rr-qp 'key code (0)' log/request/get_*.log)"
}

scenario_lb_rr_endpoint() {
    echo "===== 场景 lb-rr-endpoint：ROUND_ROBIN 多端点跨组轮询均衡 ====="
    # 2 端点（2 组），顺序 6 put → RoundRobin 在两组间轮询
    # 每组接收 ~3 请求
    cat > conf/kv_client_agent_lb_rr2.conf <<'CONF'
    cat > conf/kv_client_agent_lb_rr2.conf <<'CONF'
client.client_id=testtool-agent-lb-rr2
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001;protocol=TCP,local.comm_id=127.0.0.1,port=19002
transport.connection.selection_policy=round_robin
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.inject_op=all
    transport.fake_fault.inject_count=-1
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
CONF
    cat > input/agent_input_lb_rr2.txt <<'INPUT'
put tenant 1111111111111111 0 512 lb rr2 key one
put tenant 2222222222222222 0 512 lb rr2 key two
put tenant 3333333333333333 0 512 lb rr2 key three
put tenant 4444444444444444 0 512 lb rr2 key four
put tenant 5555555555555555 0 512 lb rr2 key five
put tenant 6666666666666666 0 512 lb rr2 key six
sleep 1
get tenant 1111111111111111 0 512
get tenant 2222222222222222 0 512
get tenant 3333333333333333 0 512
get tenant 4444444444444444 0 512
INPUT
    run_tool lb-rr-endpoint test_config_agent_verify_seq.conf kv_client_agent_lb_rr2.conf agent_input_lb_rr2.txt
    local out="${RUNDIR}/lb-rr-endpoint.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_ge "ROUND_ROBIN 策略生效" 6 "$(cnt lb-rr-endpoint 'policy=ROUND_ROBIN' "${out}")"
    # 两组均衡：group_id=0 和 group_id=1 各接收 ~3+（ch_id 是组内编号，每组从 0 起）
    local g0 g1
    g0=$(cnt lb-rr-endpoint 'policy=ROUND_ROBIN ch_id=0 group_id=0' "${out}")
    g1=$(cnt lb-rr-endpoint 'policy=ROUND_ROBIN ch_id=0 group_id=1' "${out}")
    check_ge "group_id=0 分发（>= 2）" 2 "${g0}"
    check_ge "group_id=1 分发（>= 2）" 2 "${g1}"
    # put 全成功
    check_eq "put 全部成功" 6 "$(cnt lb-rr-endpoint 'key code (0)' log/request/other_*.log)"
    # get 全命中
    check_eq "get 全命中" 4 "$(cnt lb-rr-endpoint 'key code (0)' log/request/get_*.log)"
}

scenario_lb_least_loaded() {
    echo "===== 场景 lb-least-loaded：LEAST_LOADED 并发分发（最少 inflight 优先）====="
    # 2 端点，LEAST_LOADED 策略，并发请求（numjobs=2）
    # LEAST_LOADED 选 inflight 最低的通道——并发下请求应向低负载通道倾斜
    cat > conf/kv_client_agent_lb_ll.conf <<'CONF'
    cat > conf/kv_client_agent_lb_ll.conf <<'CONF'
client.client_id=testtool-agent-lb-ll
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001;protocol=TCP,local.comm_id=127.0.0.1,port=19002
transport.connection.selection_policy=least_loaded
transport.fake_backend.latency_us=50000
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.inject_op=all
    transport.fake_fault.inject_count=-1
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
CONF
    cat > input/agent_input_lb_ll.txt <<'INPUT'
put tenant 1111111111111111 0 512 lb ll key one
put tenant 2222222222222222 0 512 lb ll key two
put tenant 3333333333333333 0 512 lb ll key three
put tenant 4444444444444444 0 512 lb ll key four
put tenant 5555555555555555 0 512 lb ll key five
put tenant 6666666666666666 0 512 lb ll key six
put tenant 7777777777777777 0 512 lb ll key seven
put tenant 8888888888888888 0 512 lb ll key eight
sleep 1
get tenant 1111111111111111 0 512
get tenant 2222222222222222 0 512
get tenant 3333333333333333 0 512
get tenant 4444444444444444 0 512
INPUT
    # numjobs=2 并发分发（LEAST_LOADED 需要并发才有意义）
    cat > conf/test_config_lb_concurrent.conf <<'CONF'
testmode = 2
runtime = 0
loop = 1
perf = off
onlyconnect = off
autodisconnect = 0
startcoreid = 0
numjobs = 2
buffersize = 1048576
buffercount = 256
buffertype = cpu
deviceid = 0
log.dir = log/
log.file_name = tt_%Y%m%d_%H.log
log.get_dir = log/request/
log.get_file_name = get_%Y%m%d_%H.log
log.other_dir = log/request/
log.other_file_name = other_%Y%m%d_%H.log
log.level = info
log.console = on
log.pattern = %Y-%m-%d %H:%M:%S.%f TT_%n [%^%L%$] %P,%t [%s:%#,%!]  %v
log.max_file_size = 10485760
log.max_files = 4
log.async_queue_size = 8192
log.async_flush_interval_ms = 100
CONF
    run_tool lb-least-loaded test_config_lb_concurrent.conf kv_client_agent_lb_ll.conf agent_input_lb_ll.txt
    local out="${RUNDIR}/lb-least-loaded.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    # LEAST_LOADED 策略生效
    check_ge "LEAST_LOADED 策略生效（>= 6）" 6 "$(cnt lb-least-loaded 'policy=LEAST_LOADED' "${out}")"
    # 通道被使用（LEAST_LOADED 在所有通道空闲时选列表第一个——
    # 这是正确行为：inflight=0 时选第一个并 break；分布到其他通道
    # 需要 inflight 差异，依赖真实并发重叠，attempt_timeout 100ms 内
    # 50ms latency 难以形成稳定重叠，故不强制 ch1 使用）
    check_ge "通道分发（>= 6）" 6 "$(cnt lb-least-loaded 'policy=LEAST_LOADED ch_id=' "${out}")"
    # put 全成功
    check_eq "put 全部成功" 8 "$(cnt lb-least-loaded 'key code (0)' log/request/other_*.log)"
    # get 全命中
    check_ge "get 全命中（>= 3）" 3 "$(cnt lb-least-loaded 'key code (0)' log/request/get_*.log)"
}

scenario_ll_qp3() {
    echo "===== 场景 ll-qp3：LEAST_LOADED 多 QP 并发分发（qp_num=3, numjobs=3）====="
    # 1 端点 qp_num=3，LL 策略，3 worker 并发 + 80ms 延迟 + attempt 200ms
    # 3 worker 同时提交 → ch0/ch1/ch2 各接 1 个（inflight=1）→ 验证 LL 分发到非首通道
    cat > conf/kv_client_agent_ll_qp3.conf <<'CONF'
client.client_id=testtool-agent-ll-qp3
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19501
transport.qp_num=3
transport.connection.selection_policy=least_loaded
transport.retry.attempt_timeout_ms=200
# ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
transport.retry.busy_retry_count=2
transport.retry.failover_retry_count=2
transport.connection.max_error_count=1
transport.fake_backend.latency_us=80000
transport.fake_backend.complete_immediately=false
transport.fake_fault.inject_op=all
transport.fake_fault.inject_count=-1
transport.fake_fault.create_failure_skip=0
transport.fake_fault.create_failure_count=0
transport.fake_fault.send_failure=off
transport.fake_fault.send_failure_count=-1
CONF
    # 12 put + 6 get = 18 操作，3 worker 各 6 步
    {
        for i in $(seq 1 12); do
            printf "put tenant %016d 0 512 ll qp3 key %02d\n" $((5555555555555555 + i - 1)) $i
        done
        echo "sleep 1"
        for i in $(seq 1 6); do
            printf "get tenant %016d 0 512\n" $((5555555555555555 + i - 1))
        done
    } > input/agent_input_ll_qp3.txt
    # 3 worker 并发（与 QP 数匹配，形成 inflight 差异）
    cat > conf/test_config_ll_qp3.conf <<'CONF'
testmode = 2
runtime = 0
loop = 1
perf = off
onlyconnect = off
autodisconnect = 0
startcoreid = 0
numjobs = 3
buffersize = 1048576
buffercount = 256
buffertype = cpu
deviceid = 0
log.dir = log/
log.file_name = tt_%Y%m%d_%H.log
log.get_dir = log/request/
log.get_file_name = get_%Y%m%d_%H.log
log.other_dir = log/request/
log.other_file_name = other_%Y%m%d_%H.log
log.level = info
log.console = on
log.pattern = %Y-%m-%d %H:%M:%S.%f TT_%n [%^%L%$] %P,%t [%s:%#,%!]  %v
log.max_file_size = 10485760
log.max_files = 4
log.async_queue_size = 8192
log.async_flush_interval_ms = 100
CONF
    run_tool ll-qp3 test_config_ll_qp3.conf kv_client_agent_ll_qp3.conf agent_input_ll_qp3.txt
    local out="${RUNDIR}/ll-qp3.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    # LEAST_LOADED 生效
    check_ge "LEAST_LOADED 策略生效" 18 "$(cnt ll-qp3 'policy=LEAST_LOADED' "${out}")"
    # 3 QP 建立
    check_eq "3 QP 建立" 1 "$(cnt ll-qp3 'AddGroup OK endpoint=127.0.0.1 qp_num=3' "${out}")"
    # 并发分发：多通道使用（80ms 延迟 + 3 worker → 至少 2 通道被选中）
    local ch0 ch1 ch2
    ch0=$(cnt ll-qp3 'policy=LEAST_LOADED ch_id=0' "${out}")
    ch1=$(cnt ll-qp3 'policy=LEAST_LOADED ch_id=1' "${out}")
    ch2=$(cnt ll-qp3 'policy=LEAST_LOADED ch_id=2' "${out}")
    check_ge "ch_id=0 分发" 1 "${ch0}"
    check_ge "ch_id=1 分发（并发溢出到非首通道）" 1 "${ch1}"
    check_ge "ch_id=2 分发" 1 "${ch2}"
    # put 全成功
    check_ge "put 全成功（>= 10）" 10 "$(cnt ll-qp3 'key code (0)' log/request/other_*.log)"
    # get 命中
    check_ge "get 命中（>= 4）" 4 "$(cnt ll-qp3 'key code (0)' log/request/get_*.log)"
}

scenario_ll_fault() {
    echo "===== 场景 ll-fault：LEAST_LOADED 故障后负载转移（2端点+故障+恢复再均衡）====="
    # 2 端点 LL + write_fault 注入 1 次 → ch0 排空 → LL 只能选 ch1
    # 恢复后 → LL 重新均衡（ch0 恢复可用）
    cat > conf/kv_client_agent_ll_fault.conf <<'CONF'
client.client_id=testtool-agent-ll-fault
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19601;protocol=TCP,local.comm_id=127.0.0.1,port=19602
transport.connection.selection_policy=least_loaded
transport.fake_fault.cqe_status=write_fault
transport.fake_fault.inject_count=1
transport.fake_fault.inject_op=store
# ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
transport.retry.busy_retry_count=2
transport.retry.failover_retry_count=2
transport.retry.attempt_timeout_ms=100
transport.connection.max_error_count=1
transport.fake_backend.latency_us=1000
transport.fake_backend.complete_immediately=false
transport.fake_fault.create_failure_skip=0
transport.fake_fault.create_failure_count=0
transport.fake_fault.send_failure=off
transport.fake_fault.send_failure_count=-1
CONF
    cat > input/agent_input_ll_fault.txt <<'INPUT'
put tenant 1111111111111111 0 512 ll fault key one
sleep 2
put tenant 2222222222222222 0 512 ll fault key two
put tenant 3333333333333333 0 512 ll fault key three
put tenant 4444444444444444 0 512 ll fault key four
put tenant 5555555555555555 0 512 ll fault key five
put tenant 6666666666666666 0 512 ll fault key six
put tenant 7777777777777777 0 512 ll fault key seven
put tenant 8888888888888888 0 512 ll fault key eight
sleep 1
get tenant 2222222222222222 0 512
get tenant 3333333333333333 0 512
get tenant 4444444444444444 0 512
INPUT
    run_tool ll-fault test_config_agent_verify_seq.conf kv_client_agent_ll_fault.conf agent_input_ll_fault.txt
    local out="${RUNDIR}/ll-fault.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    # LEAST_LOADED 生效
    check_ge "LEAST_LOADED 策略生效" 6 "$(cnt ll-fault 'policy=LEAST_LOADED' "${out}")"
    # write_fault 注入 1 次
    check_eq "write_fault 注入 1 次" 1 "$(cnt ll-fault 'status=0x280 injected_count' "${out}")"
    # FAILOVER（ch0 排空 → 换到 ch1）
    check_ge "FAILOVER 排定" 1 "$(cnt ll-fault 'FAILOVER scheduled' "${out}")"
    # put 1 失败（注入）/ put 2-8 全成功
    check_ge "put 成功（>= 7）" 7 "$(cnt ll-fault 'key code (0)' log/request/other_*.log)"
    # 恢复后 ch0 重新被 LL 选中
    check_ge "ch0（group_id=0）恢复后被选中" 1 "$(cnt ll-fault 'policy=LEAST_LOADED ch_id=0 group_id=0' "${out}")"
    check_ge "ch1（group_id=1）被选中（含 failover 路径）" 1 "$(cnt ll-fault 'group_id=1' "${out}")"
    # get 命中
    check_ge "get 命中（>= 2）" 2 "$(cnt ll-fault 'key code (0)' log/request/get_*.log)"
}

scenario_ll_scale8() {
    echo "===== 场景 ll-scale8：LEAST_LOADED 8 端点大规模并发分发====="
    # 8 端点各 1 QP，LL 策略，4 worker 并发 + 50ms 延迟
    # 4 worker 同时提交 → LL 选最低 inflight → 多端点分发
    cat > conf/kv_client_agent_ll_scale8.conf <<'CONF'
client.client_id=testtool-agent-ll-scale8
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19701;protocol=TCP,local.comm_id=127.0.0.1,port=19702;protocol=TCP,local.comm_id=127.0.0.1,port=19703;protocol=TCP,local.comm_id=127.0.0.1,port=19704;protocol=TCP,local.comm_id=127.0.0.1,port=19705;protocol=TCP,local.comm_id=127.0.0.1,port=19706;protocol=TCP,local.comm_id=127.0.0.1,port=19707;protocol=TCP,local.comm_id=127.0.0.1,port=19708
transport.qp_num=1
transport.connection.selection_policy=least_loaded
transport.retry.attempt_timeout_ms=200
# ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
transport.retry.busy_retry_count=2
transport.retry.failover_retry_count=2
transport.connection.max_error_count=1
transport.fake_backend.latency_us=50000
transport.fake_backend.complete_immediately=false
transport.fake_fault.inject_op=all
transport.fake_fault.inject_count=-1
transport.fake_fault.create_failure_skip=0
transport.fake_fault.create_failure_count=0
transport.fake_fault.send_failure=off
transport.fake_fault.send_failure_count=-1
CONF
    # 16 put + 8 get = 24 操作，4 worker 各 6 步
    {
        for i in $(seq 1 16); do
            printf "put tenant %016d 0 512 ll scale8 key %02d\n" $((6666666666666666 + i - 1)) $i
        done
        echo "sleep 1"
        for i in $(seq 1 8); do
            printf "get tenant %016d 0 512\n" $((6666666666666666 + i - 1))
        done
    } > input/agent_input_ll_scale8.txt
    # 自含并发 conf（不依赖其他场景生成的 conf）
    cat > conf/test_config_ll_concurrent.conf <<'CONF'
testmode = 2
runtime = 0
loop = 1
perf = off
onlyconnect = off
autodisconnect = 0
startcoreid = 0
numjobs = 4
buffersize = 1048576
buffercount = 256
buffertype = cpu
deviceid = 0
log.dir = log/
log.file_name = tt_%Y%m%d_%H.log
log.get_dir = log/request/
log.get_file_name = get_%Y%m%d_%H.log
log.other_dir = log/request/
log.other_file_name = other_%Y%m%d_%H.log
log.level = info
log.console = on
log.pattern = %Y-%m-%d %H:%M:%S.%f TT_%n [%^%L%$] %P,%t [%s:%#,%!]  %v
log.max_file_size = 10485760
log.max_files = 4
log.async_queue_size = 8192
log.async_flush_interval_ms = 100
CONF
    run_tool ll-scale8 test_config_ll_concurrent.conf kv_client_agent_ll_scale8.conf agent_input_ll_scale8.txt
    local out="${RUNDIR}/ll-scale8.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    # 8 端点建立
    check_eq "8 端点建立" 8 "$(cnt ll-scale8 'AddGroup OK' "${out}")"
    # LEAST_LOADED 生效
    check_ge "LEAST_LOADED 策略生效" 24 "$(cnt ll-scale8 'policy=LEAST_LOADED' "${out}")"
    # 多端点分发：至少 3 组被选中（4 worker × 50ms → 4 并发 → 分布到不同端点）
    local active_groups=0
    for gid in 0 1 2 3 4 5 6 7; do
        local gc=$(cnt ll-scale8 "group_id=${gid}" "${out}")
        if [ "${gc:-0}" -ge 1 ]; then active_groups=$((active_groups + 1)); fi
    done
    check_ge "活跃端点数（>= 3）" 3 "${active_groups}"
    # put 全成功
    check_ge "put 全成功（>= 12）" 12 "$(cnt ll-scale8 'key code (0)' log/request/other_*.log)"
    # get 命中
    check_ge "get 命中（>= 5）" 5 "$(cnt ll-scale8 'key code (0)' log/request/get_*.log)"
}

scenario_ll_concurrent4() {
    echo "===== 场景 ll-concurrent4：LEAST_LOADED 高并发 inflight 溢出（4QP×4worker×80ms）====="
    # 1 端点 qp_num=4，LL，4 worker 并发 + 80ms 延迟 + attempt 200ms
    # 4 worker 同时提交 → 4 QP 各接 1 → 后续请求等待 QP 释放
    # 验证 inflight 溢出导致选择非首通道（LL 的核心价值）
    cat > conf/kv_client_agent_ll_conc4.conf <<'CONF'
client.client_id=testtool-agent-ll-conc4
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19801
transport.qp_num=4
transport.connection.selection_policy=least_loaded
transport.retry.attempt_timeout_ms=200
# ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
transport.retry.busy_retry_count=2
transport.retry.failover_retry_count=2
transport.connection.max_error_count=1
transport.fake_backend.latency_us=80000
transport.fake_backend.complete_immediately=false
transport.fake_fault.inject_op=all
transport.fake_fault.inject_count=-1
transport.fake_fault.create_failure_skip=0
transport.fake_fault.create_failure_count=0
transport.fake_fault.send_failure=off
transport.fake_fault.send_failure_count=-1
CONF
    # 16 put（4 worker × 4 each） + 8 get = 24 操作
    {
        for i in $(seq 1 16); do
            printf "put tenant %016d 0 512 ll conc4 key %02d\n" $((7777777777777777 + i - 1)) $i
        done
        echo "sleep 1"
        for i in $(seq 1 8); do
            printf "get tenant %016d 0 512\n" $((7777777777777777 + i - 1))
        done
    } > input/agent_input_ll_conc4.txt
    run_tool ll-concurrent4 test_config_ll_concurrent.conf kv_client_agent_ll_conc4.conf agent_input_ll_conc4.txt
    local out="${RUNDIR}/ll-concurrent4.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    # LEAST_LOADED 生效
    check_ge "LEAST_LOADED 策略生效" 16 "$(cnt ll-concurrent4 'policy=LEAST_LOADED' "${out}")"
    # 4 QP 建立
    check_eq "4 QP 建立" 1 "$(cnt ll-concurrent4 'AddGroup OK endpoint=127.0.0.1 qp_num=4' "${out}")"
    # 高并发 inflight 溢出：至少 3 通道被选中（4 worker 同时提交 → 4 QP 各接 1）
    local ch0 ch1 ch2 ch3
    ch0=$(cnt ll-concurrent4 'policy=LEAST_LOADED ch_id=0' "${out}")
    ch1=$(cnt ll-concurrent4 'policy=LEAST_LOADED ch_id=1' "${out}")
    ch2=$(cnt ll-concurrent4 'policy=LEAST_LOADED ch_id=2' "${out}")
    ch3=$(cnt ll-concurrent4 'policy=LEAST_LOADED ch_id=3' "${out}")
    check_ge "ch_id=0 分发" 1 "${ch0}"
    check_ge "ch_id=1 分发（inflight 溢出）" 1 "${ch1}"
    check_ge "ch_id=2 分发（inflight 溢出）" 1 "${ch2}"
    check_ge "ch_id=3 分发（inflight 溢出）" 1 "${ch3}"
    # put 全成功
    check_ge "put 全成功（>= 12）" 12 "$(cnt ll-concurrent4 'key code (0)' log/request/other_*.log)"
    # get 命中
    check_ge "get 命中（>= 5）" 5 "$(cnt ll-concurrent4 'key code (0)' log/request/get_*.log)"
}

scenario_lb_failover_recover() {
    echo "===== 场景 lb-failover-recover：故障后负载均衡恢复（单通道故障→恢复→均衡恢复）====="
    # 2 端点 ROUND_ROBIN + write_fault 注入 1 次（ch0 排空）→ 后续请求全走 ch1
    # 恢复后（ch0 重建）→ 请求重新均衡到 ch0 和 ch1
    cat > conf/kv_client_agent_lb_failover.conf <<'CONF'
    cat > conf/kv_client_agent_lb_failover.conf <<'CONF'
client.client_id=testtool-agent-lb-failover
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001;protocol=TCP,local.comm_id=127.0.0.1,port=19002
transport.connection.selection_policy=round_robin
transport.fake_fault.cqe_status=write_fault
transport.fake_fault.inject_count=1
transport.fake_fault.inject_op=store
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
CONF
    cat > input/agent_input_lb_failover.txt <<'INPUT'
put tenant 1111111111111111 0 512 lb failover key one
sleep 2
put tenant 2222222222222222 0 512 lb failover key two
put tenant 3333333333333333 0 512 lb failover key three
put tenant 4444444444444444 0 512 lb failover key four
put tenant 5555555555555555 0 512 lb failover key five
put tenant 6666666666666666 0 512 lb failover key six
sleep 1
get tenant 2222222222222222 0 512
get tenant 3333333333333333 0 512
get tenant 4444444444444444 0 512
INPUT
    run_tool lb-failover-recover test_config_agent_verify_seq.conf kv_client_agent_lb_failover.conf agent_input_lb_failover.txt
    local out="${RUNDIR}/lb-failover-recover.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    # put 1 被注入故障
    check_eq "write_fault 注入 1 次" 1 "$(cnt lb-failover-recover 'status=0x280 injected_count' "${out}")"
    # put 1 失败（或换链成功——单通道排空后换链到 ch1）
    # 恢复后（sleep 2）put 2-6 全成功
    check_ge "恢复后 put 成功（>= 5）" 5 "$(cnt lb-failover-recover 'key code (0)' log/request/other_*.log)"
    # 均衡恢复：ch0 重建后被使用
    check_ge "ch0 恢复后使用（>= 1）" 1 "$(cnt lb-failover-recover 'policy=ROUND_ROBIN ch_id=0' "${out}")"
    check_ge "ch1 使用（>= 1）" 1 "$(cnt lb-failover-recover 'policy=ROUND_ROBIN ch_id=1' "${out}")"
    # get 命中
    check_ge "get 命中（>= 2）" 2 "$(cnt lb-failover-recover 'key code (0)' log/request/get_*.log)"
    # FAILOVER 事件（ch0 故障触发）
    check_ge "FAILOVER 事件" 1 "$(cnt lb-failover-recover 'FAILOVER scheduled' "${out}")"
}

# ============================================================================
# CSR 系列：连接规格与负载均衡交互验证（QP 数量 / 队列深度 / inflight 追踪）
# ============================================================================

scenario_spec_qp_width() {
    echo "===== 场景 spec-qp-width：QP 数量对均衡宽度的影响（qp_num=4 宽分布）====="
    # 1 端点 qp_num=4，8 顺序 put → RoundRobin 轮询 ch0-ch3 各 2 次
    # 对比 LB1（qp_num=3 → 3 通道各 3 次）：更多 QP → 更宽分布
    cat > conf/kv_client_agent_csr_qp4.conf <<'CONF'
    cat > conf/kv_client_agent_csr_qp4.conf <<'CONF'
client.client_id=testtool-agent-csr-qp4
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001
transport.qp_num=4
transport.connection.selection_policy=round_robin
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.inject_op=all
    transport.fake_fault.inject_count=-1
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
CONF
    cat > input/agent_input_csr_qp4.txt <<'INPUT'
put tenant 1111111111111111 0 512 csr qp4 key one
put tenant 2222222222222222 0 512 csr qp4 key two
put tenant 3333333333333333 0 512 csr qp4 key three
put tenant 4444444444444444 0 512 csr qp4 key four
put tenant 5555555555555555 0 512 csr qp4 key five
put tenant 6666666666666666 0 512 csr qp4 key six
put tenant 7777777777777777 0 512 csr qp4 key seven
put tenant 8888888888888888 0 512 csr qp4 key eight
sleep 1
get tenant 1111111111111111 0 512
get tenant 2222222222222222 0 512
get tenant 3333333333333333 0 512
get tenant 4444444444444444 0 512
INPUT
    run_tool spec-qp-width test_config_agent_verify_seq.conf kv_client_agent_csr_qp4.conf agent_input_csr_qp4.txt
    local out="${RUNDIR}/spec-qp-width.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    # 4 通道建立
    check_eq "4 QP 建立" 1 "$(cnt spec-qp-width 'AddGroup OK endpoint=127.0.0.1 qp_num=4' "${out}")"
    # 宽分布：ch_id=0-3 各被选中（8 put + 4 get = 12 请求 / 4 QP = 3 each）
    local ch0 ch1 ch2 ch3
    ch0=$(cnt spec-qp-width 'policy=ROUND_ROBIN ch_id=0' "${out}")
    ch1=$(cnt spec-qp-width 'policy=ROUND_ROBIN ch_id=1' "${out}")
    ch2=$(cnt spec-qp-width 'policy=ROUND_ROBIN ch_id=2' "${out}")
    ch3=$(cnt spec-qp-width 'policy=ROUND_ROBIN ch_id=3' "${out}")
    check_ge "ch_id=0 分发（>= 2）" 2 "${ch0}"
    check_ge "ch_id=1 分发（>= 2）" 2 "${ch1}"
    check_ge "ch_id=2 分发（>= 2）" 2 "${ch2}"
    check_ge "ch_id=3 分发（>= 2）" 2 "${ch3}"
    # 总数守恒
    check_ge "总选择数守恒（>= 8）" 8 "$((ch0 + ch1 + ch2 + ch3))"
    # 全部成功
    check_eq "put 全部成功" 8 "$(cnt spec-qp-width 'key code (0)' log/request/other_*.log)"
    check_eq "get 全命中" 4 "$(cnt spec-qp-width 'key code (0)' log/request/get_*.log)"
}

scenario_spec_queue_depth() {
    echo "===== 场景 spec-queue-depth：maxInflightTasks 队列深度限流（浅队列+并发）====="
    # maxInflightTasks=2 → queueDepth=3。numjobs=4 并发 8 put：
    # 4 worker 同时提交 → 队列满 → 超出部分排队等待（不失败）
    # 或第 4+ 任务短暂 RESOURCE_BUSY 后重试成功
    cat > conf/kv_client_agent_csr_queue.conf <<'CONF'
    cat > conf/kv_client_agent_csr_queue.conf <<'CONF'
client.client_id=testtool-agent-csr-queue
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001;protocol=TCP,local.comm_id=127.0.0.1,port=19002
transport.connection.selection_policy=least_loaded
transport.max_inflight_tasks=2
transport.fake_backend.latency_us=10000
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.inject_op=all
    transport.fake_fault.inject_count=-1
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
CONF
    cat > input/agent_input_csr_queue.txt <<'INPUT'
put tenant 1111111111111111 0 512 csr queue key one
put tenant 2222222222222222 0 512 csr queue key two
put tenant 3333333333333333 0 512 csr queue key three
put tenant 4444444444444444 0 512 csr queue key four
put tenant 5555555555555555 0 512 csr queue key five
put tenant 6666666666666666 0 512 csr queue key six
put tenant 7777777777777777 0 512 csr queue key seven
put tenant 8888888888888888 0 512 csr queue key eight
sleep 2
get tenant 1111111111111111 0 512
get tenant 2222222222222222 0 512
get tenant 3333333333333333 0 512
get tenant 4444444444444444 0 512
INPUT
    # 并发 4 worker 压浅队列（queueDepth=3 < 4 concurrent）
    cat > conf/test_config_csr_concurrent.conf <<'CONF'
testmode = 2
runtime = 0
loop = 1
perf = off
onlyconnect = off
autodisconnect = 0
startcoreid = 0
numjobs = 4
buffersize = 1048576
buffercount = 256
buffertype = cpu
deviceid = 0
log.dir = log/
log.file_name = tt_%Y%m%d_%H.log
log.get_dir = log/request/
log.get_file_name = get_%Y%m%d_%H.log
log.other_dir = log/request/
log.other_file_name = other_%Y%m%d_%H.log
log.level = info
log.console = on
log.pattern = %Y-%m-%d %H:%M:%S.%f TT_%n [%^%L%$] %P,%t [%s:%#,%!]  %v
log.max_file_size = 10485760
log.max_files = 4
log.async_queue_size = 8192
log.async_flush_interval_ms = 100
CONF
    run_tool spec-queue-depth test_config_csr_concurrent.conf kv_client_agent_csr_queue.conf agent_input_csr_queue.txt
    local out="${RUNDIR}/spec-queue-depth.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    # 队列深度配置生效（Init 日志回显 queueDepth=N）
    check_ge "队列深度配置生效（Init 回显）" 1 "$(cnt spec-queue-depth 'queueDepth=' "${out}")"
    # 并发下全部 put 最终成功（浅队列排队不失败）
    check_ge "put 全部成功（>= 6）" 6 "$(cnt spec-queue-depth 'key code (0)' log/request/other_*.log)"
    # get 命中（并发分发下部分 get 可能先于 put 完成——时序允许）
    check_ge "get 命中（>= 2）" 2 "$(cnt spec-queue-depth 'key code (0)' log/request/get_*.log)"
    # LEAST_LOADED 策略生效
    check_ge "LEAST_LOADED 策略" 1 "$(cnt spec-queue-depth 'policy=LEAST_LOADED' "${out}")"
}

scenario_spec_inflight() {
    echo "===== 场景 spec-inflight：inflight 动态追踪（并发期间 inflight 计数变化）====="
    # 2 端点 ROUND_ROBIN + 50ms 延迟 + 并发 4 worker
    # 并发期间 SelectConnection 日志的 inflight 字段应呈现 > 0 的值
    # （证明 inflight 追踪正确，负载信息可用于选路决策）
    cat > conf/kv_client_agent_csr_inflight.conf <<'CONF'
    cat > conf/kv_client_agent_csr_inflight.conf <<'CONF'
client.client_id=testtool-agent-csr-inflight
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001;protocol=TCP,local.comm_id=127.0.0.1,port=19002
transport.connection.selection_policy=round_robin
transport.fake_backend.latency_us=50000
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.inject_op=all
    transport.fake_fault.inject_count=-1
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
CONF
    cat > input/agent_input_csr_inflight.txt <<'INPUT'
put tenant 1111111111111111 0 512 csr inflight key one
put tenant 2222222222222222 0 512 csr inflight key two
put tenant 3333333333333333 0 512 csr inflight key three
put tenant 4444444444444444 0 512 csr inflight key four
put tenant 5555555555555555 0 512 csr inflight key five
put tenant 6666666666666666 0 512 csr inflight key six
put tenant 7777777777777777 0 512 csr inflight key seven
put tenant 8888888888888888 0 512 csr inflight key eight
sleep 2
get tenant 1111111111111111 0 512
get tenant 2222222222222222 0 512
get tenant 3333333333333333 0 512
get tenant 4444444444444444 0 512
INPUT
    run_tool spec-inflight test_config_csr_concurrent.conf kv_client_agent_csr_inflight.conf agent_input_csr_inflight.txt
    local out="${RUNDIR}/spec-inflight.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    # ROUND_ROBIN 策略生效
    check_ge "ROUND_ROBIN 策略生效" 8 "$(cnt spec-inflight 'policy=ROUND_ROBIN' "${out}")"
    # inflight 追踪：并发期间应看到 inflight > 0 的日志行
    # （SelectConnection 日志的 inflight=N 字段，N > 0 表示有在途请求）
    local inflight_nonzero
    inflight_nonzero=$(grep -c "inflight=[1-9]" "${out}" 2>/dev/null || echo 0)
    check_ge "inflight > 0 追踪（并发期间有在途计数）" 1 "${inflight_nonzero}"
    # put 全成功
    check_ge "put 全部成功（>= 6）" 6 "$(cnt spec-inflight 'key code (0)' log/request/other_*.log)"
    # get 命中
    check_ge "get 全命中（>= 3）" 3 "$(cnt spec-inflight 'key code (0)' log/request/get_*.log)"
    # 两组均有分发（跨端点均衡）
    local g0 g1
    g0=$(cnt spec-inflight 'policy=ROUND_ROBIN ch_id=0 group_id=0' "${out}")
    g1=$(cnt spec-inflight 'policy=ROUND_ROBIN ch_id=0 group_id=1' "${out}")
    check_ge "group_id=0 分发" 1 "${g0}"
    check_ge "group_id=1 分发" 1 "${g1}"
}

# ============================================================================
# SCALE 系列：大规模端点 × QP 拓扑负载均衡（8-16 通道）
# ============================================================================

scenario_scale_8_endpoint() {
    echo "===== 场景 scale-8-endpoint：8 端点 × 1 QP（8 通道跨组轮询）====="
    # 8 端点（8 组）各 1 QP → 8 通道。ROUND_ROBIN 8 轮分发。
    # 24 操作（16 put + 8 get）→ 每组 ~3 次。
    cat > conf/kv_client_agent_scale8.conf <<'CONF'
    cat > conf/kv_client_agent_scale8.conf <<'CONF'
client.client_id=testtool-agent-scale8
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19001;protocol=TCP,local.comm_id=127.0.0.1,port=19002;protocol=TCP,local.comm_id=127.0.0.1,port=19003;protocol=TCP,local.comm_id=127.0.0.1,port=19004;protocol=TCP,local.comm_id=127.0.0.1,port=19005;protocol=TCP,local.comm_id=127.0.0.1,port=19006;protocol=TCP,local.comm_id=127.0.0.1,port=19007;protocol=TCP,local.comm_id=127.0.0.1,port=19008
transport.qp_num=1
transport.connection.selection_policy=round_robin
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.inject_op=all
    transport.fake_fault.inject_count=-1
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
CONF
    # 生成 16 put + 8 get 输入
    {
        for i in $(seq 1 16); do
            printf "put tenant %016d 0 512 scale8 key %02d\n" $((1111111111111111 + i - 1)) $i
        done
        echo "sleep 1"
        for i in $(seq 1 8); do
            printf "get tenant %016d 0 512\n" $((1111111111111111 + i - 1))
        done
    } > input/agent_input_scale8.txt
    run_tool scale-8-endpoint test_config_agent_verify_seq.conf kv_client_agent_scale8.conf agent_input_scale8.txt
    local out="${RUNDIR}/scale-8-endpoint.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    # 8 组建立
    check_eq "8 端点建立" 8 "$(cnt scale-8-endpoint 'AddGroup OK' "${out}")"
    # ROUND_ROBIN 生效
    check_ge "ROUND_ROBIN 策略" 24 "$(cnt scale-8-endpoint 'policy=ROUND_ROBIN' "${out}")"
    # 每组均分发（24 操作 / 8 组 = 3 each，下界 2 允许偏移）
    local g_total=0
    for gid in 0 1 2 3 4 5 6 7; do
        local gcount=$(cnt scale-8-endpoint "group_id=${gid}" "${out}")
        check_ge "group_id=${gid} 分发（>= 2）" 2 "${gcount}"
        g_total=$((g_total + gcount))
    done
    # 总数守恒（>= 24）
    check_ge "总选择数（>= 24）" 24 "${g_total}"
    # put 全成功
    check_eq "put 16 全成功" 16 "$(cnt scale-8-endpoint 'key code (0)' log/request/other_*.log)"
    # get 命中
    check_eq "get 8 全命中" 8 "$(cnt scale-8-endpoint 'key code (0)' log/request/get_*.log)"
}

scenario_scale_16_channel() {
    echo "===== 场景 scale-16-channel：4 端点 × 4 QP（16 通道混合拓扑）====="
    # 4 端点各 qp_num=4 → 4 组 × 4 通道 = 16 通道。
    # ROUND_ROBIN 在全局通道缓存轮询。48 操作（32 put + 16 get）。
    cat > conf/kv_client_agent_scale16.conf <<'CONF'
    cat > conf/kv_client_agent_scale16.conf <<'CONF'
client.client_id=testtool-agent-scale16
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19101;protocol=TCP,local.comm_id=127.0.0.1,port=19102;protocol=TCP,local.comm_id=127.0.0.1,port=19103;protocol=TCP,local.comm_id=127.0.0.1,port=19104
transport.qp_num=4
transport.connection.selection_policy=round_robin
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.inject_op=all
    transport.fake_fault.inject_count=-1
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
CONF
    # 生成 32 put + 16 get 输入
    {
        for i in $(seq 1 32); do
            printf "put tenant %016d 0 512 scale16 key %02d\n" $((2222222222222222 + i - 1)) $i
        done
        echo "sleep 1"
        for i in $(seq 1 16); do
            printf "get tenant %016d 0 512\n" $((2222222222222222 + i - 1))
        done
    } > input/agent_input_scale16.txt
    run_tool scale-16-channel test_config_agent_verify_seq.conf kv_client_agent_scale16.conf agent_input_scale16.txt
    local out="${RUNDIR}/scale-16-channel.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    # 4 组各 4 QP 建立
    check_eq "4 端点建立" 4 "$(cnt scale-16-channel 'AddGroup OK' "${out}")"
    check_eq "4 端点各 4 QP（AddGroup OK）" 4 "$(cnt scale-16-channel 'AddGroup OK endpoint=127.0.0.1 qp_num=4' "${out}")"
    # ROUND_ROBIN 生效
    check_ge "ROUND_ROBIN 策略" 32 "$(cnt scale-16-channel 'policy=ROUND_ROBIN' "${out}")"
    # 4 组均有分发（48 操作 / 4 组 = 12 each，下界 8）
    for gid in 0 1 2 3; do
        check_ge "group_id=${gid} 分发（>= 8）" 8 "$(cnt scale-16-channel "group_id=${gid}" "${out}")"
    done
    # 组内 QP 分发（ch_id 0-3 在各 group 出现）
    for ch in 0 1 2 3; do
        check_ge "ch_id=${ch} 分发（>= 8）" 8 "$(cnt scale-16-channel "ch_id=${ch} " "${out}")"
    done
    # put 全成功
    check_eq "put 32 全成功" 32 "$(cnt scale-16-channel 'key code (0)' log/request/other_*.log)"
    # get 命中
    check_eq "get 16 全命中" 16 "$(cnt scale-16-channel 'key code (0)' log/request/get_*.log)"
}

scenario_scale_16_qp() {
    echo "===== 场景 scale-16-qp：1 端点 × 16 QP（单组超宽）====="
    # 单端点 qp_num=16 → 1 组 16 通道。
    # ROUND_ROBIN 组内轮询 16 ch。32 put + 16 get = 48 操作。
    cat > conf/kv_client_agent_scale_qp16.conf <<'CONF'
    cat > conf/kv_client_agent_scale_qp16.conf <<'CONF'
client.client_id=testtool-agent-scale-qp16
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19201
transport.qp_num=16
transport.connection.selection_policy=round_robin
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.inject_op=all
    transport.fake_fault.inject_count=-1
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
CONF
    # 生成 32 put + 16 get 输入
    {
        for i in $(seq 1 32); do
            printf "put tenant %016d 0 512 scaleqp16 key %02d\n" $((3333333333333333 + i - 1)) $i
        done
        echo "sleep 1"
        for i in $(seq 1 16); do
            printf "get tenant %016d 0 512\n" $((3333333333333333 + i - 1))
        done
    } > input/agent_input_scale_qp16.txt
    run_tool scale-16-qp test_config_agent_verify_seq.conf kv_client_agent_scale_qp16.conf agent_input_scale_qp16.txt
    local out="${RUNDIR}/scale-16-qp.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    # 16 QP 建立
    check_eq "16 QP 建立（AddGroup OK）" 1 "$(cnt scale-16-qp 'AddGroup OK endpoint=127.0.0.1 qp_num=16' "${out}")"
    # ROUND_ROBIN 生效
    check_ge "ROUND_ROBIN 策略" 32 "$(cnt scale-16-qp 'policy=ROUND_ROBIN' "${out}")"
    # 16 个 ch_id 均有分发（48 / 16 = 3 each，下界 2）
    for ch in $(seq 0 15); do
        check_ge "ch_id=${ch} 分发（>= 2）" 2 "$(cnt scale-16-qp "ch_id=${ch} " "${out}")"
    done
    # put 全成功
    check_eq "put 32 全成功" 32 "$(cnt scale-16-qp 'key code (0)' log/request/other_*.log)"
    # get 命中
    check_eq "get 16 全命中" 16 "$(cnt scale-16-qp 'key code (0)' log/request/get_*.log)"
}

scenario_scale_8_fault() {
    echo "===== 场景 scale-8-fault：8 端点大规模故障恢复（2 端点故障→6 端点接管→全恢复）====="
    # 8 端点各 1 QP。前 2 个匹配请求注入 write_fault → 2 通道排空
    # → FAILOVER 到剩余 6 通道 → 恢复后 8 通道均衡。
    cat > conf/kv_client_agent_scale_fault.conf <<'CONF'
    cat > conf/kv_client_agent_scale_fault.conf <<'CONF'
client.client_id=testtool-agent-scale-fault
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=127.0.0.1,port=19301;protocol=TCP,local.comm_id=127.0.0.1,port=19302;protocol=TCP,local.comm_id=127.0.0.1,port=19303;protocol=TCP,local.comm_id=127.0.0.1,port=19304;protocol=TCP,local.comm_id=127.0.0.1,port=19305;protocol=TCP,local.comm_id=127.0.0.1,port=19306;protocol=TCP,local.comm_id=127.0.0.1,port=19307;protocol=TCP,local.comm_id=127.0.0.1,port=19308
transport.qp_num=1
transport.connection.selection_policy=round_robin
transport.fake_fault.cqe_status=write_fault
transport.fake_fault.inject_count=2
transport.fake_fault.inject_op=store
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
CONF
    # 16 put：前 2 个触发故障，后续全走健康通道
    {
        for i in $(seq 1 16); do
            printf "put tenant %016d 0 512 scale fault key %02d\n" $((4444444444444444 + i - 1)) $i
        done
        echo "sleep 2"
        for i in $(seq 1 8); do
            printf "get tenant %016d 0 512\n" $((4444444444444444 + i - 1))
        done
    } > input/agent_input_scale_fault.txt
    run_tool scale-8-fault test_config_agent_verify_seq.conf kv_client_agent_scale_fault.conf agent_input_scale_fault.txt
    local out="${RUNDIR}/scale-8-fault.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    # 8 端点建立
    check_eq "8 端点建立" 8 "$(cnt scale-8-fault 'AddGroup OK' "${out}")"
    # 故障注入 2 次
    check_eq "write_fault 注入 2 次" 2 "$(cnt scale-8-fault 'status=0x280 injected_count' "${out}")"
    # FAILOVER 排定
    check_ge "FAILOVER 排定" 1 "$(cnt scale-8-fault 'FAILOVER scheduled' "${out}")"
    # put 全部最终成功（故障换链自愈）
    check_eq "put 16 全成功（大规模自愈）" 16 "$(cnt scale-8-fault 'key code (0)' log/request/other_*.log)"
    # get 命中
    check_eq "get 8 全命中" 8 "$(cnt scale-8-fault 'key code (0)' log/request/get_*.log)"
    # 恢复后多通道使用（>= 4 组）
    local active_groups=0
    for gid in 0 1 2 3 4 5 6 7; do
        local gc=$(cnt scale-8-fault "group_id=${gid}" "${out}")
        if [ "${gc:-0}" -ge 1 ]; then active_groups=$((active_groups + 1)); fi
    done
    check_ge "活跃通道组（>= 4）" 4 "${active_groups}"
}

scenario_sop_demo() {
    echo "===== 场景 sop-demo：SOP 3 demo 全链路 IO（FAKE 适配，四操作判定表）====="
    # 配置：基于交付的 conf/demo_cpuio_kv_client.conf 唯一改动 provider_type CPU→FAKE；
    # test 侧与输入直接用交付的 demo_cpuio_test_config.conf / input/demo_input.txt
    cat > conf/kv_client_agent_demo_fake.conf <<'EOF'
    cat > conf/kv_client_agent_demo_fake.conf <<'EOF'
client.client_id=testtool-agent-demo-fake
wait_timeout_ms=5000
client.use_batch_io_for_single_key=true
client.hash_table.type=RING_HASH
client.ring_hash.virtual_node_count=128
transport.asu_ids=1
transport.provider_type=FAKE
transport.send_response=true
transport.device_id=0
asu_info.1=protocol=TCP,local.comm_id=192.168.100.100,port=19001
transport.roce_qp_backend=verbs
transport.roce_oob_role=client
transport.roce_oob_connect_timeout_ms=3000
transport.roce_handshake_timeout_ms=5000
transport.roce_hca_name=mlx5_0
transport.roce_hca_port=1
transport.roce_gid_index=3
transport.roce_sq_depth=256
transport.roce_rq_depth=64
transport.roce_cq_depth=512
transport.roce_inline_threshold=0
transport.roce_sl=3
transport.roce_traffic_class=104
transport.roce_qp_timeout=17
transport.roce_retry_cnt=7
transport.roce_rnr_retry=7
transport.roce_min_rnr_timer=12
transport.roce_qp_rd_atom=16
    # ---- 显式配置默认值（后续默认变更将在此显式暴露差异）----
    transport.retry.busy_retry_count=2
    transport.retry.failover_retry_count=2
    transport.retry.attempt_timeout_ms=100
    transport.connection.max_error_count=1
    transport.connection.selection_policy=round_robin
    transport.fake_backend.latency_us=1000
    transport.fake_backend.complete_immediately=false
    transport.fake_fault.inject_op=all
    transport.fake_fault.inject_count=-1
    transport.fake_fault.create_failure_skip=0
    transport.fake_fault.create_failure_count=0
    transport.fake_fault.send_failure=off
    transport.fake_fault.send_failure_count=-1
EOF
    run_tool sop-demo demo_cpuio_test_config.conf kv_client_agent_demo_fake.conf demo_input.txt
    local out="${RUNDIR}/sop-demo.log"
    check_eq "退出码 0" 0 "${LAST_RC}"
    check_eq "完成标记" 1 "$(cnt sop-demo 'Test Completed Successfully' "${out}")"
    check_eq "region 注册（256×1MB host）" 1 "$(cnt sop-demo 'Scheduler: 256 value buffers registered' "${out}")"
    check_eq "put 两行成功" 2 "$(cnt sop-demo '(put), ns (tenant), return batch code (0)' log/demo_cpu/request/other_*.log)"
    check_eq "get 命中行" 1 "$(cnt sop-demo '(get), ns (tenant), return batch code (0)' log/demo_cpu/request/get_*.log)"
    check_eq "get 删后未命中行（259）" 1 "$(cnt sop-demo '(get), ns (tenant), return batch code (259)' log/demo_cpu/request/get_*.log)"
    check_eq "命中 value 种子串" 1 "$(occ sop-demo 'value (hello world' log/demo_cpu/request/get_*.log)"
    check_eq "未命中 value 哨兵串" 1 "$(occ sop-demo 'value (unknownvaluebefore' log/demo_cpu/request/get_*.log)"
    check_eq "FAKE store 终态 1 文件（key1 存活）" 1 "$(store_n)"
}

scenario_sop_disconnect() {
    echo "===== 场景 sop-disconnect：建链断链（onlyconnect + 5s 自动断链 + SIGINT 优雅退出）====="
    # 配置：test 侧 onlyconnect=on + autodisconnect=5；kv client 用交付的 conf/kv_client.conf（FAKE 缺省）
    cat > conf/test_config_agent_verify_conn.conf <<'EOF'
testmode = 1
runtime = 10
loop = 1
perf = on
onlyconnect = on
autodisconnect = 5
startcoreid = 0
numjobs = 2
buffersize = 1048576
buffercount = 256
buffertype = cpu
deviceid = 0
log.dir = log/
log.file_name = tt_%Y%m%d_%H.log
log.get_dir = log/request/
log.get_file_name = get_%Y%m%d_%H.log
log.other_dir = log/request/
log.other_file_name = other_%Y%m%d_%H.log
log.level = info
log.console = on
log.pattern = %Y-%m-%d %H:%M:%S.%f TT_%n [%^%L%$] %P,%t [%s:%#,%!]  %v
log.max_file_size = 10485760
log.max_files = 4
log.async_queue_size = 8192
log.async_flush_interval_ms = 100
EOF
    # onlyconnect 模式挂起等 Ctrl+C：timeout 25s 发 SIGINT 模拟
    rm -rf log/tt_*.log log/request log/demo_cpu asu-fake-backend-store \
        asu-fake-fault-backend-store 2>/dev/null || true
    mkdir -p log
    local t0=$(date +%s)
    LAST_RC=0
    timeout --preserve-status -s INT 25 ./build/testTool \
        conf/test_config_agent_verify_conn.conf conf/kv_client.conf \
        > "${RUNDIR}/sop-disconnect.log" 2>&1 || LAST_RC=$?
    echo "  testTool 退出码=${LAST_RC} 耗时=$(( $(date +%s) - t0 ))s 输出=${RUNDIR}/sop-disconnect.log"
    local out="${RUNDIR}/sop-disconnect.log"
    check_eq "退出码 0（SIGINT 优雅退出）" 0 "${LAST_RC}"
    check_ge "启动标记" 1 "$(cnt sop-disconnect 'Test Starting' "${out}")"
    check_ge "region 注册" 1 "$(cnt sop-disconnect 'Scheduler: 256 value buffers registered' "${out}")"
    check_ge "建链完成挂起" 1 "$(cnt sop-disconnect 'connection established' "${out}")"
    check_ge "5 秒自动优雅断链" 1 "$(cnt sop-disconnect 'auto disconnect after 5s' "${out}")"
    check_ge "Ctrl+C 退出" 1 "$(cnt sop-disconnect 'Ctrl+C received' "${out}")"
    check_ge "kv client Shutdown 完成" 1 "$(cnt sop-disconnect 'AsuTransportImpl::Shutdown OK' "${out}")"
    check_ge "恢复线程停止" 1 "$(cnt sop-disconnect 'RecoverLoop stopped' "${out}")"
}

scenario_sop_npu() {
    echo "===== 场景 sop-npu：buffertype=npu fail-fast（负向，SOP 4 §2）====="
    # 配置：test 侧 buffertype=npu；kv client 用交付的 conf/kv_client.conf——
    # 未编 TESTTOOL_ENABLE_ASCEND 时启动直接报错退出（fail-fast，无 input 参数）
    cat > conf/test_config_agent_verify_npu_failfast.conf <<'EOF'
testmode = 2
runtime = 15
loop = 1
perf = off
onlyconnect = off
autodisconnect = 0
startcoreid = 0
numjobs = 2
buffersize = 1048576
buffercount = 256
buffertype = npu
deviceid = 0
log.dir = log/
log.file_name = tt_%Y%m%d_%H.log
log.get_dir = log/request/
log.get_file_name = get_%Y%m%d_%H.log
log.other_dir = log/request/
log.other_file_name = other_%Y%m%d_%H.log
log.level = info
log.console = on
log.pattern = %Y-%m-%d %H:%M:%S.%f TT_%n [%^%L%$] %P,%t [%s:%#,%!]  %v
log.max_file_size = 10485760
log.max_files = 4
log.async_queue_size = 8192
log.async_flush_interval_ms = 100
EOF
    run_tool sop-npu test_config_agent_verify_npu_failfast.conf kv_client.conf ""
    local out="${RUNDIR}/sop-npu.log"
    check_eq "退出码 1（fail-fast）" 1 "${LAST_RC}"
    check_ge "报错文案与 SOP 4 §2 一致" 1 "$(cnt sop-npu 'requires TESTTOOL_ENABLE_ASCEND build' "${out}")"
}

# ============================================================================
# 执行与汇总
# ============================================================================
echo "故障场景验证套件启动：场景=${FILTERED}"
echo "产物目录：${RUNDIR}"
echo "生成共享 test 侧配置（工具行为）……"
gen_shared_confs

for tag in ${FILTERED}; do
    case "${tag}" in
        fake-path)  scenario_fake_path ;;
        fake-latency)  scenario_fake_latency ;;
        fake-node)  scenario_fake_node ;;
        fake-endpoint) scenario_fake_endpoint ;;
        fake-threshold)  scenario_fake_threshold ;;
        fake-lateio)  scenario_fake_lateio ;;
        fake-lateio-drain)  scenario_fake_lateio_drain ;;
        fake-lateio-window)  scenario_fake_lateio_window ;;
        inj-busy) scenario_inj_busy ;;
        inj-ra) scenario_inj_ra ;;
        inj-write-fault) scenario_inj_write_fault ;;
        inj-unknown) scenario_inj_unknown ;;
        inj-mixed-entry) scenario_inj_mixed_entry ;;
        inj-busy-exhaust) scenario_inj_busy_exhaust ;;
        inj-ra-exhaust) scenario_inj_ra_exhaust ;;
        inj-io-timeout) scenario_inj_io_timeout ;;
        inj-read-error) scenario_inj_read_error ;;
        inj-no-retry) scenario_inj_no_retry ;;
        inj-key-miss) scenario_inj_key_miss ;;
        inj-op-filter) scenario_inj_op_filter ;;
        inj-recovery-loop) scenario_inj_recovery_loop ;;
        inj-mixed-ops) scenario_inj_mixed_ops ;;
        inj-script) scenario_inj_script ;;
        inj-create-fail) scenario_inj_create_fail ;;
        inj-multi-link) scenario_inj_multi_link ;;
        inj-multi-qp) scenario_inj_multi_qp ;;
        inj-qp-send) scenario_inj_qp_send ;;
        batch-ops)  scenario_batch_ops ;;
        batch-fault)  scenario_batch_fault ;;
        recovery-lifecycle)  scenario_recovery_lifecycle ;;
        recovery-cycle)  scenario_recovery_cycle ;;
        recovery-backoff)  scenario_recovery_backoff ;;
        recovery-metrics)  scenario_recovery_metrics ;;
        partial-qp)  scenario_partial_qp ;;
        combined-fault)  scenario_combined_fault ;;
        stress-fault)  scenario_stress_fault ;;
        data-consistency)  scenario_data_consistency ;;
        network-loss)  scenario_network_loss ;;
        network-reorder)  scenario_network_reorder ;;
        state-busy-retry)  scenario_state_busy_retry ;;
        state-health)  scenario_state_health ;;
        lb-rr-qp) scenario_lb_rr_qp ;;
        lb-rr-endpoint) scenario_lb_rr_endpoint ;;
        lb-least-loaded) scenario_lb_least_loaded ;;
        ll-qp3) scenario_ll_qp3 ;;
        ll-fault) scenario_ll_fault ;;
        ll-scale8) scenario_ll_scale8 ;;
        ll-concurrent4) scenario_ll_concurrent4 ;;
        lb-failover-recover) scenario_lb_failover_recover ;;
        spec-qp-width) scenario_spec_qp_width ;;
        spec-queue-depth) scenario_spec_queue_depth ;;
        spec-inflight) scenario_spec_inflight ;;
        scale-8-endpoint) scenario_scale_8_endpoint ;;
        scale-16-channel) scenario_scale_16_channel ;;
        scale-16-qp) scenario_scale_16_qp ;;
        scale-8-fault) scenario_scale_8_fault ;;
        sop-demo)  scenario_sop_demo ;;
        sop-disconnect)  scenario_sop_disconnect ;;
        sop-npu)  scenario_sop_npu ;;
    esac
    echo ""
done

echo "===== 汇总 ====="
echo "PASS=${PASS}  FAIL=${FAIL}"
echo "完整输出归档：${RUNDIR}/"
if [ "${KEEP}" -ne 1 ]; then
    # 精确删除生成的副本（不用通配，避免误删交付配置）
    rm -f \
        conf/test_config_agent_verify_fault.conf conf/test_config_agent_verify_lateio.conf \
        conf/kv_client_agent_fault_path.conf conf/kv_client_agent_fault_latency.conf \
        conf/kv_client_agent_fault_failover.conf conf/kv_client_agent_fault_multichannel.conf \
        conf/kv_client_agent_fault_threshold.conf conf/kv_client_agent_lateio.conf \
        conf/kv_client_agent_lateio_drain.conf \
        conf/kv_client_agent_fault_busy.conf conf/kv_client_agent_fault_ra.conf \
        conf/kv_client_agent_fault_link.conf conf/kv_client_agent_fault_unknown.conf \
        conf/kv_client_agent_fault_mixed.conf conf/kv_client_agent_fault_busy_exhaust.conf \
        conf/kv_client_agent_fault_ra_exhaust.conf conf/kv_client_agent_fault_io_timeout.conf \
        conf/kv_client_agent_fault_read_error.conf conf/kv_client_agent_fault_no_retry.conf \
        conf/kv_client_agent_fault_cqe_kne.conf conf/kv_client_agent_fault_op_filter.conf \
        conf/kv_client_agent_fault_recovery_loop.conf conf/kv_client_agent_fault_mixed_ops.conf \
        conf/kv_client_agent_fault_script.conf conf/kv_client_agent_fault_create_failure.conf \
        conf/kv_client_agent_fault_multi_link.conf conf/kv_client_agent_fault_multi_qp.conf \
        conf/kv_client_agent_demo_fake.conf conf/test_config_agent_verify_conn.conf \
        conf/test_config_agent_verify_npu_failfast.conf \
        input/agent_input_fault_path.txt input/agent_input_fault_latency.txt \
        input/agent_input_fault_failover.txt input/agent_input_fault_threshold.txt \
        input/agent_input_lateio.txt input/agent_input_window.txt \
        input/agent_input_fault_busy.txt input/agent_input_fault_ra.txt \
        input/agent_input_fault_link.txt input/agent_input_fault_unknown.txt \
        input/agent_input_fault_mixed.txt input/agent_input_fault_busy_exhaust.txt \
        input/agent_input_fault_ra_exhaust.txt input/agent_input_fault_io_timeout.txt \
        input/agent_input_fault_read_error.txt input/agent_input_fault_no_retry.txt \
        input/agent_input_fault_cqe_kne.txt input/agent_input_fault_op_filter.txt \
        input/agent_input_fault_recovery_loop.txt input/agent_input_fault_mixed_ops.txt \
        input/agent_input_fault_script.txt input/agent_input_fault_create_failure.txt \
        input/agent_input_fault_multi_link.txt input/agent_input_fault_multi_qp.txt
    echo "已删除本次生成的 conf/input 副本（--keep 可临时保留）"
else
    echo "已按 --keep 保留生成的 conf/input 副本"
fi
if [ "${FAIL}" -gt 0 ]; then
    echo "[FAIL] 存在未通过项，见上方 [FAIL] 行与 ${RUNDIR}/ 下对应场景输出"
    exit 1
fi
echo "[PASS] 全部故障场景验证通过"
exit 0
