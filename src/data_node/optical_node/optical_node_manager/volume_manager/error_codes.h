#pragma once

/**
 * @file error_codes.h
 * @brief 错误码定义
 */

namespace volumemanager {

/**
 * @brief 卷管理器与光盘节点共用的错误码
 * 光盘节点将 WRTask::last_error_code 以 int32_t 写入运行快照。
 * 0～23 沿用旧管理器的编号，新增错误码在末尾追加。
 */
enum class ErrorCode {
    SUCCESS = 0,                  // 成功
    FILE_NOT_FOUND = 1,           // 文件未找到
    INVALID_PATH = 2,             // 无效路径
    VOLUME_FULL = 3,              // 卷镜像已满
    VOLUME_NOT_FOUND = 4,         // 卷镜像未找到
    VOLUME_ALREADY_EXISTS = 5,    // 镜像目录中已有同卷号的镜像
    INVALID_VOLUME_FORMAT = 6,    // 无效的卷镜像格式
    INODE_NOT_FOUND = 7,          // inode 未找到
    SERIALIZATION_ERROR = 8,      // 序列化或反序列化错误
    IO_ERROR = 9,                 // I/O 错误
    OUT_OF_MEMORY = 10,           // 内存不足
    INVALID_VOLUME_ID = 11,       // 无效的卷镜像 ID
    READ_DELAY = 12,              // 异步读取已受理
    TASK_NOT_FOUND = 13,          // 任务未找到
    TASK_NOT_FINISH = 14,         // 读产物尚未就绪
    TASK_ALREADY_FINISH = 15,     // 读产物已消费
    INVALID_PARAMETER = 16,       // 无效参数
    MANAGER_NOT_READY = 17,       // 光盘节点管理器未处于 RUNNING 状态
    VOLUME_FULL_NO_READABLE = 18, // 镜像目录已满且没有可换出的读镜像
    READ_FAILED = 19,             // 读阶段失败
    WRITE_FAILED = 20,            // 写任务前置失败
    COMPRESS_FAILED = 21,         // 压缩阶段失败
    PACK_FAILED = 22,             // 封装阶段失败
    BURN_FAILED = 23,             // 刻录阶段失败
    TEMP_QUOTA_EXCEEDED = 24,     // 压缩暂存或分片预算不足
    RAW_CACHE_FULL = 25,          // 写缓存暂时不足，释放额度后可重试
    SLICE_REQUIRED = 26,          // 文件需要分片接收或分片采集
    VOLUME_BUSY = 27,             // 镜像正在使用或逐出中
    TASK_CANCELLED = 28           // 异步读取在交接前被取消
};

/**
 * @brief 将错误码转换为描述字符串
 * @param code 错误码
 * @return 错误描述字符串
 */
const char* GetErrorMessage(ErrorCode code);

} // namespace volumemanager
