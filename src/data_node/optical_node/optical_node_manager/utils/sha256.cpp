#include "sha256.h"

#include <cerrno>
#include <fcntl.h>
#include <unistd.h>
#include <utility>
#include <vector>

namespace optical_node_manager {

Sha256::Sha256() : context_(EVP_MD_CTX_new(), EVP_MD_CTX_free) {
    if (context_ && EVP_DigestInit_ex(context_.get(), EVP_sha256(), nullptr) != 1)
        context_.reset();
}

void Sha256::Update(const uint8_t* data, size_t len) {
    if (!context_ || !len) return;
    if (!data || EVP_DigestUpdate(context_.get(), data, len) != 1)
        context_.reset();
}

std::string Sha256::FinalHex() {
    auto context = std::move(context_);
    unsigned char digest[EVP_MAX_MD_SIZE];
    unsigned int length = 0;
    if (!context || EVP_DigestFinal_ex(context.get(), digest, &length) != 1 || length != 32)
        return {};

    constexpr char digits[] = "0123456789abcdef";
    std::string hex(length * 2, '0');
    for (size_t i = 0; i < length; ++i) {
        hex[2 * i] = digits[digest[i] >> 4];
        hex[2 * i + 1] = digits[digest[i] & 0x0f];
    }
    return hex;
}

bool Sha256FileHex(const std::string& path, std::string* out_hex) {
    if (!out_hex) return false;
    out_hex->clear();
    Sha256 hash;
    if (!hash.IsValid()) return false;

    std::vector<uint8_t> buffer(1u << 20);
    const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) return false;
    ssize_t n;
    do {
        n = ::read(fd, buffer.data(), buffer.size());
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) break;
        hash.Update(buffer.data(), static_cast<size_t>(n));
    } while (hash.IsValid());
    ::close(fd);
    if (n != 0) return false;
    *out_hex = hash.FinalHex();
    return !out_hex->empty();
}

}  // namespace optical_node_manager
