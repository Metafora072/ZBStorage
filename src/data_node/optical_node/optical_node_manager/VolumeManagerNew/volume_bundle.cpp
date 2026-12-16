#include "volume_bundle.h"
#include "volume_manager.h"
#include "serializer.h"
#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

namespace volumemanager {
namespace {
using File = std::unique_ptr<FILE, decltype(&std::fclose)>;
using Record = std::array<uint64_t, 4>;
// 与 V4 一样按本机字节序逐字段存储。首条是版本标识、卷号、镜像长度和元文件长度。
// 后续每条对应一个非空数据区间，依次为源编号、源偏移、长度和逻辑卷内偏移。
constexpr uint64_t manifestV1 = 0x5a42504c414e0001ULL;
constexpr size_t recordBytes = 4 * sizeof(uint64_t);

std::string PartPath(const std::string& root, uint64_t id) {
    return root + "/" + std::to_string(id) + ".zst";
}

bool WriteRecord(FILE* out, const Record& r) {
    return std::fwrite(r.data(), 1, recordBytes, out) == recordBytes;
}

bool Finish(File& f) {
    if (std::fflush(f.get()) || ::fsync(::fileno(f.get()))) return false;
    return std::fclose(f.release()) == 0;
}

bool SyncDirectory(const std::string& path) {
    const int fd = ::open(path.c_str(), O_DIRECTORY | O_RDONLY | O_CLOEXEC);
    if (fd < 0) return false;
    const bool ok = ::fsync(fd) == 0;
    return ::close(fd) == 0 && ok;
}

// 只回收本次独占创建的目录。构建期间源路径保持有效，失败可重用原批次。
struct PendingDirectory {
    std::string path;
    bool owned = false;
    ~PendingDirectory() {
        if (owned) {
            std::error_code ec;
            std::filesystem::remove_all(path, ec);
        }
    }
};

File OpenRegular(const std::string& path, uint64_t& bytes) {
    const int fd = ::open(path.c_str(), O_RDONLY | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK);
    if (fd < 0) return {nullptr, std::fclose};
    struct stat st{};
    if (::fstat(fd, &st) == 0 && S_ISREG(st.st_mode)) {
        bytes = static_cast<uint64_t>(st.st_size);
        if (auto* file = ::fdopen(fd, "rb")) return {file, std::fclose};
    }
    ::close(fd);
    return {nullptr, std::fclose};
}
} // namespace

ErrorCode VolumeManager::PublishBundle(const std::string& directory, const VolumeMetadata& volume,
                                        const std::vector<PackEntry>& batch) {
    PendingDirectory tmp{directory + ".building.XXXXXX"};
    if (!::mkdtemp(tmp.path.data())) return ErrorCode::IO_ERROR;
    tmp.owned = true;
    File meta(std::fopen((tmp.path + "/volume.meta").c_str(), "wbx"), std::fclose);
    File plan(std::fopen((tmp.path + "/manifest").c_str(), "wbx"), std::fclose);
    if (!meta || !plan) return ErrorCode::IO_ERROR;
    const uint64_t size = volume.user_data_offset + volume.user_data_size;
    if (!WriteRecord(plan.get(), {manifestV1, volume.volume_id, size, volume.user_data_offset}))
        return ErrorCode::IO_ERROR;

    std::vector<uint8_t> buffer;
    auto append = [&] {
        return std::fwrite(buffer.data(), 1, buffer.size(), meta.get()) == buffer.size();
    };
    auto status = Serializer::SerializeVolumeMetadata(volume, buffer);
    if (status != ErrorCode::SUCCESS) return status;
    if (!append()) return ErrorCode::IO_ERROR;
    uint64_t cursor = volume.user_data_offset;
    // 一个暂存段可能被多个条目引用，甚至跨卷。每卷仅为每个源文件建立一个名字。
    std::unordered_map<const StagingFile*, uint64_t> sources;
    auto add = [&](const std::string& path, const StagingRef& file, uint64_t offset, uint64_t length) {
        if (!file || offset > file->bytes || length > file->bytes - offset || length > size - cursor)
            return false;
        if (!length) return file->synced.get() == ErrorCode::SUCCESS;
        const auto [it, inserted] = sources.emplace(file.get(), sources.size());
        if (inserted) {
            const auto link = PartPath(tmp.path, it->second);
            if (::link(path.c_str(), link.c_str()) != 0) return false;
            struct stat st{};
            if (::lstat(link.c_str(), &st) || !S_ISREG(st.st_mode) || st.st_dev != file->device ||
                st.st_ino != file->inode || static_cast<uint64_t>(st.st_size) != file->bytes)
                return false;
        }
        if (!WriteRecord(plan.get(), {it->second, offset, length, cursor})) return false;
        cursor += length;
        return true;
    };

    for (const auto& entry : batch) {
        const auto& m = entry.metadata;
        status = Serializer::SerializeFileMetadata(m, buffer);
        if (status != ErrorCode::SUCCESS) return status;
        if (!append() || cursor != m.offset_in_volume) return ErrorCode::IO_ERROR;
        if (entry.file) {
            const auto& source = entry.segment ? entry.segment->path : entry.staging_path;
            if (!add(source, entry.file, entry.segment_offset, m.compressed_size))
                return ErrorCode::IO_ERROR;
        } else {
            for (const auto& frame : entry.frames)
                if (!add(frame.path, frame.file, 0, frame.compressed_bytes)) return ErrorCode::IO_ERROR;
        }
        if (cursor - m.offset_in_volume != m.compressed_size) return ErrorCode::IO_ERROR;
    }
    if (cursor != size || ::ftello(meta.get()) != static_cast<off_t>(volume.user_data_offset))
        return ErrorCode::SERIALIZATION_ERROR;
    for (const auto& source : sources)
        if (source.first->synced.get() != ErrorCode::SUCCESS) return ErrorCode::IO_ERROR;
    if (!Finish(meta) || !Finish(plan) || !SyncDirectory(tmp.path)) return ErrorCode::IO_ERROR;

    std::string published = directory;
    if (::renameat2(AT_FDCWD, tmp.path.c_str(), AT_FDCWD, directory.c_str(), RENAME_NOREPLACE))
        return errno == EEXIST ? ErrorCode::INVALID_VOLUME_ID : ErrorCode::IO_ERROR;
    tmp.path.swap(published);
    if (!SyncDirectory(temp_dir_)) return ErrorCode::IO_ERROR;
    tmp.owned = false;
    return ErrorCode::SUCCESS;
}

ErrorCode StreamVolumeBundle(const std::string& directory, uint64_t volume_id,
                             const VolumeSink& sink) try {
    if (!sink || !volume_id || directory.empty() || directory.find('\0') != std::string::npos)
        return ErrorCode::INVALID_PARAMETER;
    uint64_t planBytes, metaBytes;
    auto plan = OpenRegular(directory + "/manifest", planBytes);
    auto meta = OpenRegular(directory + "/volume.meta", metaBytes);
    if (!plan || !meta) return ErrorCode::IO_ERROR;
    Record header{};
    if (planBytes < recordBytes || planBytes % recordBytes ||
        std::fread(header.data(), 1, recordBytes, plan.get()) != recordBytes ||
        header[0] != manifestV1 || header[1] != volume_id || header[3] != metaBytes ||
        metaBytes < VOLUME_METADATA_SIZE || metaBytes > header[2])
        return ErrorCode::INVALID_VOLUME_FORMAT;
    const uint64_t size = header[2];
    VolumeMetadata volume;
    std::vector<uint8_t> block(VOLUME_METADATA_SIZE);
    if (ReadExactAt(::fileno(meta.get()), 0, block.data(), block.size()) != ErrorCode::SUCCESS ||
        Serializer::DeserializeVolumeMetadata(block, volume) != ErrorCode::SUCCESS ||
        !Serializer::ValidateVolumeMetadata(volume) || volume.volume_id != volume_id ||
        volume.user_data_offset != metaBytes || volume.user_data_size != size - metaBytes ||
        size > volume.volume_size) return ErrorCode::INVALID_VOLUME_FORMAT;
    block.resize(1 << 20);
    auto emit = [&](FILE* file, uint64_t offset, uint64_t count) {
        while (count) {
            const size_t n = std::min<uint64_t>(count, block.size());
            auto ret = ReadExactAt(::fileno(file), offset, block.data(), n);
            if (ret != ErrorCode::SUCCESS) return ret;
            ret = sink(block.data(), n);
            if (ret != ErrorCode::SUCCESS) return ret;
            offset += n;
            count -= n;
        }
        return ErrorCode::SUCCESS;
    };
    auto ret = emit(meta.get(), 0, metaBytes);
    if (ret != ErrorCode::SUCCESS) return ret;
    uint64_t cursor = metaBytes;
    for (uint64_t i = 1; i < planBytes / recordBytes; ++i) {
        Record r{};
        if (std::fread(r.data(), 1, recordBytes, plan.get()) != recordBytes)
            return ErrorCode::IO_ERROR;
        const auto [id, offset, length, target] = r;
        if (target != cursor || !length || length > size - cursor) return ErrorCode::INVALID_VOLUME_FORMAT;
        uint64_t bytes;
        auto source = OpenRegular(PartPath(directory, id), bytes);
        if (!source) return ErrorCode::IO_ERROR;
        if (offset > bytes || length > bytes - offset) return ErrorCode::INVALID_VOLUME_FORMAT;
        ret = emit(source.get(), offset, length);
        if (ret != ErrorCode::SUCCESS) return ret;
        cursor += length;
    }
    return cursor == size ? ErrorCode::SUCCESS : ErrorCode::INVALID_VOLUME_FORMAT;
} catch (const std::bad_alloc&) {
    return ErrorCode::OUT_OF_MEMORY;
} catch (...) {
    return ErrorCode::IO_ERROR;
}

} // namespace volumemanager
