#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>

#include <openssl/evp.h>

namespace optical_node_manager {

// 一次流式计算独占一个 EVP 上下文。初始化或更新失败后，不能再输出部分数据的摘要。
class Sha256 {
public:
    Sha256();
    void Update(const uint8_t* data, size_t len);
    bool IsValid() const noexcept { return context_ != nullptr; }

    // 结束当前流并释放上下文。成功返回 64 个小写十六进制字符，失败或重复结束返回空串。
    std::string FinalHex();

private:
    std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> context_;
};

// 分块读取文件，失败时清空输出。
bool Sha256FileHex(const std::string& path, std::string* out_hex);

}  // namespace optical_node_manager
