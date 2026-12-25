#pragma once

#include "error_codes.h"
#include <cstdint>
#include <cstdio>
#include <functional>
#include <optional>
#include <string>
#include <vector>

/**
 * @file async_file_io.h
 * @brief 基于随机访问接口的文件 I/O 封装
 *
 * 这里先不强行把所有调用都改成复杂框架，而是先把“可并行的底层文件操作”
 * 包装起来。后续只要把这些接口放进多线程任务里，就能做到多个文件同时读写。
 */

namespace volumemanager {

ErrorCode ReadExactAt(int fd, uint64_t offset, uint8_t* buffer, uint64_t size);
ErrorCode WriteExactAt(int fd, uint64_t offset, const uint8_t* buffer, uint64_t size);

/**
 * @brief 读取整个文件内容到内存
 * @param path 文件路径
 * @param content 输出内容
 * @param expected_size 若指定，在分配缓冲区前核对打开文件的长度
 * @return ErrorCode 操作结果
 */
ErrorCode AsyncReadAll(const std::string& path, std::vector<uint8_t>& content,
                       std::optional<uint64_t> expected_size = std::nullopt);

/**
 * @brief 从指定偏移读取指定大小的数据
 * @param path 文件路径
 * @param offset 读取偏移
 * @param size 读取大小
 * @param content 输出内容
 * @return ErrorCode 操作结果
 */
ErrorCode AsyncReadAt(const std::string& path,
                      uint64_t offset,
                      uint64_t size,
                      std::vector<uint8_t>& content);

/**
 * @brief 将内存数据写入整个文件
 * @param path 文件路径
 * @param content 写入内容
 * @return ErrorCode 操作结果
 */
ErrorCode AsyncWriteAll(const std::string& path, const std::vector<uint8_t>& content);

/// 独占创建并写入；created 表示调用者已拥有该路径，写入失败时由调用者清理。
ErrorCode WriteNewFile(const std::string& path, const std::vector<uint8_t>& data, bool& created,
                       ErrorCode collision_error = ErrorCode::IO_ERROR);
ErrorCode WriteNewFile(const std::string& path, const uint8_t* data, size_t size, bool& created,
                       ErrorCode collision_error = ErrorCode::IO_ERROR);

/// 独占创建镜像并写入首段。路径冲突返回 INVALID_VOLUME_ID。
ErrorCode CreateVolumeFile(const std::string& path, const std::vector<uint8_t>& header);

/// 在同目录临时文件中写入，写入和关闭均成功后原子替换目标。
ErrorCode WriteFileAtomically(const std::string& path,
                              const std::function<ErrorCode(std::FILE*)>& write_content);

/**
 * @brief 将内存数据写入文件指定偏移
 * @param path 文件路径
 * @param offset 写入偏移
 * @param content 写入内容
 * @return ErrorCode 操作结果
 */
ErrorCode AsyncWriteAt(const std::string& path,
                       uint64_t offset,
                       const std::vector<uint8_t>& content);

/**
 * @brief 将源文件的前 size 字节流式拷贝到目标文件的指定偏移
 *
 * 按最多 1 MiB 的块循环 pread/pwrite；
 * 不截断目标文件，目标文件须已存在（通常由先写入卷头创建）。
 *
 * @param src_path 源文件路径
 * @param dst_path 目标文件路径
 * @param dst_offset 目标文件写入偏移
 * @param size 拷贝字节数（必须等于源文件实际大小）
 * @return ErrorCode 操作结果
 */
ErrorCode CopyFileAt(const std::string& src_path,
                     const std::string& dst_path,
                     uint64_t dst_offset,
                     uint64_t size);

/// 借用已打开的目标句柄。调用方保证并发写入区间不重叠，收齐任务后负责同步和关闭。
ErrorCode CopyFileAt(const std::string& src_path, int dst_fd, uint64_t dst_offset, uint64_t size);

/**
 * @brief 将文件数据刷到存储设备
 * @param path 文件路径
 * @return ErrorCode 操作结果
 */
ErrorCode SyncFile(const std::string& path);

/**
 * @brief 删除文件
 * @param path 文件路径
 * @return ErrorCode 操作结果
 */
ErrorCode AsyncDeleteFile(const std::string& path);

} // namespace volumemanager

