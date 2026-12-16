#pragma once

// 是否打印每条 HTTP 请求（默认关闭，命令行 -d 打开）。
// 压测时应保持关闭：每请求一次日志会争用异步日志队列，实测 QPS 差 3 倍左右。
extern bool g_requestLog;

// 长连接空闲超时（毫秒），HttpData 和 StaticFileCache 共用
const int kDefaultKeepAliveMs = 5 * 60 * 1000;
