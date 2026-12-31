// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#pragma once

#include <stddef.h>
#include <new>
#include <utility>
#include <type_traits>

// Minimal vector with small-buffer optimization: up to INLINE elements live
// inside the object itself, heap is only used beyond that
// 为写回目标和待删除副本等短列表预留对象内空间，超过预留容量后改用堆存储。
template <typename T, size_t INLINE = 4>
class small_vector_t
{
public:
    // 可写迭代器直接指向连续元素，扩容迁移后原地址失效。
    typedef T* iterator;
    // 只读遍历借用同一段存储，不能通过迭代器修改列表项。
    typedef const T* const_iterator;

    // 空列表先指向自身的预留区，首次追加无需为这些槽位单独分配内存。
    small_vector_t() : data_ptr(inline_data()), cap(INLINE)
    {
    }

    // 列表生命周期结束时分别收回已构造的元素和可能存在的堆空间。
    ~small_vector_t()
    {
        // 先让每个有效元素释放自身持有的资源。
        clear();
        // 即使列表已清空，超过内联上限的容量仍表示持有堆分配。
        if (cap > INLINE)
            // 按分配时的字节数组类型归还空间，避免再次析构元素。
            delete[] reinterpret_cast<char*>(data_ptr);
    }

    // 复制列表时建立独立存储，使拆分出的写回区间可以分别修改目标集合。
    small_vector_t(const small_vector_t &other) : small_vector_t()
    {
        // 只为源列表已有的元素预留位置，无需复制其闲置容量。
        reserve(other.sz);
        // 按原顺序复制有效区间，跳过尚未构造对象的空槽。
        for (size_t i = 0; i < other.sz; i++)
            // 在目标槽位直接调用复制构造，源元素继续归原列表持有。
            new (data_ptr + i) T(other.data_ptr[i]);
        // 全部复制完成后才将这批元素计入目标列表长度。
        sz = other.sz;
    }

    // 移动构造优先接管整段堆空间，内联元素则必须迁到新对象内部。
    small_vector_t(small_vector_t &&other) noexcept : small_vector_t()
    {
        // 依据容量判断存储归属，源列表清空过也可能仍持有堆空间。
        if (other.cap > INLINE)
        {
            // 接管源列表的分配地址，已有元素无需逐个重新构造。
            data_ptr = other.data_ptr;
            // 同步接管整段分配可容纳的元素数，保留后续追加空间。
            cap = other.cap;
            // 目标只遍历和析构源列表原先已经构造的部分。
            sz = other.sz;
            // 源对象重新指向自己的预留区，解除对已转交内存的引用。
            other.data_ptr = other.inline_data();
            // 清除源长度，防止源对象析构时再处理已接管的元素。
            other.sz = 0;
            // 恢复源对象的内联容量，使它可以再次接受追加。
            other.cap = INLINE;
        }
        // 源元素位于源对象内部，不能让目标长期保存这段地址。
        else
        {
            // 用目标长度记录迁移进度，每完成一个槽位再推进到下一个。
            for (; sz < other.sz; sz++)
                // 在目标自己的内联区按相同下标移动构造元素。
                new (data_ptr + sz) T(std::move(other.data_ptr[sz]));
            // 源槽位中的对象虽已移出内容，仍需结束其生命周期。
            destroy_other(other);
        }
    }

    // 复制赋值替换现有列表内容，同时允许复用已经分配的容量。
    small_vector_t& operator=(const small_vector_t &other)
    {
        // 自赋值时保留原内容，避免先清空随后还要读取的源列表。
        if (this != &other)
        {
            // 先析构旧元素，让原槽位可以重新构造副本。
            clear();
            // 若现有槽位足够，复制较短列表时也保留原堆空间。
            reserve(other.sz);
            // 按源列表的有效长度重建内容，不受目标原长度限制。
            for (size_t i = 0; i < other.sz; i++)
                // 逐项复制到已腾空的槽位，两个列表各自管理元素。
                new (data_ptr + i) T(other.data_ptr[i]);
            // 将可访问范围更新为本次复制得到的元素数量。
            sz = other.sz;
        }
        // 返回赋值后的目标对象，供连续赋值表达式使用。
        return *this;
    }

    // 移动赋值先收回目标的旧资源，再接收源列表的元素所有权。
    small_vector_t& operator=(small_vector_t &&other) noexcept
    {
        // 自移动时不释放当前存储，否则后续接管的地址已经无效。
        if (this != &other)
        {
            // 结束目标原有元素的生命周期，清零有效长度。
            clear();
            // 目标原先使用堆空间时，切换存储前必须单独归还它。
            if (cap > INLINE)
                // 原元素已经析构，此处只释放承载它们的字节数组。
                delete[] reinterpret_cast<char*>(data_ptr);
            // 源列表的堆分配可以整体转交，即使当前有效元素很少。
            if (other.cap > INLINE)
            {
                // 用源分配地址替换目标原有的存储地址。
                data_ptr = other.data_ptr;
                // 记录接管后的可用槽位上限，供下一次追加判断。
                cap = other.cap;
                // 保留源列表的有效长度和元素顺序。
                sz = other.sz;
                // 让源列表脱离已转交的堆地址，回到自身内联区。
                other.data_ptr = other.inline_data();
                // 源对象不再拥有任何需要析构的元素。
                other.sz = 0;
                // 恢复内联容量，避免源对象析构时误释放内联区。
                other.cap = INLINE;
            }
            // 源数据嵌在对象中，只能逐项移动到目标自己的存储。
            else
            {
                // 目标旧堆地址可能已经释放，构造前先切回内联区。
                data_ptr = inline_data();
                // 后续扩容和析构都按目标自身的内联容量判断。
                cap = INLINE;
                // 从首槽重新累计长度，直到源列表所有有效项都已迁入。
                for (sz = 0; sz < other.sz; sz++)
                    // 移动构造当前元素，避免额外复制其持有的资源。
                    new (data_ptr + sz) T(std::move(other.data_ptr[sz]));
                // 析构源内联区中移出后的对象，再将源列表置空。
                destroy_other(other);
            }
        }
        // 将接管完成的目标列表作为移动赋值结果返回。
        return *this;
    }

    // 在列表尾部直接构造新项，返回该项引用供调用者继续填写。
    template <typename... Args>
    T& emplace_back(Args&&... args)
    {
        // 有效元素已占满全部槽位时，尾部还没有可写空间。
        if (sz == cap)
            // 先迁移已有元素，随后必须使用更新后的存储地址。
            grow();
        // 以旧长度定位尾槽并递增长度，将参数原样转发给元素构造函数。
        return *(new (data_ptr + sz++) T(std::forward<Args>(args)...));
    }

    // 追加已有的左值时复制一份，调用者仍可使用原对象。
    void push_back(const T &v) { emplace_back(v); }
    // 追加临时项时把它作为右值转交给尾槽构造函数。
    void push_back(T &&v) { emplace_back(std::move(v)); }

    // 调用者须保证列表非空，移除末项时立即析构它并保留槽位。
    void pop_back() { data_ptr[--sz].~T(); }

    // 按零基下标修改有效元素，调用者负责保证下标小于当前长度。
    T& operator[](size_t i) { return data_ptr[i]; }
    // 只读访问同样不检查边界，未构造的预留槽位不可读取。
    const T& operator[](size_t i) const { return data_ptr[i]; }
    // 对非空列表返回首项引用，允许直接修改原元素。
    T& front() { return data_ptr[0]; }
    // 用有效长度定位最后一项，空列表调用会使下标下溢。
    T& back() { return data_ptr[sz-1]; }
    // 从非空只读列表借用首项，无需复制元素。
    const T& front() const { return data_ptr[0]; }
    // 从非空只读列表取得末项，忽略尾部未使用的容量。
    const T& back() const { return data_ptr[sz-1]; }

    // 批量删除借用这里的连续地址并配合 size 读取，列表仍拥有存储。
    T* data() { return data_ptr; }
    // 提供连续元素的只读视图，列表迁移或销毁后不可继续使用。
    const T* data() const { return data_ptr; }
    // 返回有效项数，批量提交据此确定要生成多少个子操作。
    size_t size() const { return sz; }
    // 返回无需再次分配即可容纳的元素总数，包含尚未使用的槽位。
    size_t capacity() const { return cap; }
    // 清空后即使仍持有堆空间，只要没有有效元素就视为空列表。
    bool empty() const { return sz == 0; }
    // 以容量识别存储位置，删除元素不会自动切回内联区。
    bool is_inline() const { return cap <= INLINE; }

    // 暴露有效区间起点，供写回路径逐项查找已记录的 OSD。
    iterator begin() { return data_ptr; }
    // 尾后位置只用于终止遍历，查找返回该位置表示目标尚未记录。
    iterator end() { return data_ptr + sz; }
    // 只读遍历从首槽开始，空列表的起点与终点重合。
    const_iterator begin() const { return data_ptr; }
    // 将只读遍历限制在有效元素内，排除剩余预留空间。
    const_iterator end() const { return data_ptr + sz; }

    // 清除全部列表项并保留分配，便于重放写入时重新记录目标。
    void clear()
    {
        // 用原长度走完所有已构造的槽位，空列表直接跳过。
        for (size_t i = 0; i < sz; i++)
            // 原地构造的元素需要逐项显式析构。
            data_ptr[i].~T();
        // 析构完毕后将有效范围归零，下一次追加从首槽开始。
        sz = 0;
    }

    // Grows only; inline storage is kept unless n exceeds INLINE
    // 保证至少有 n 个元素槽位，扩容时迁移现有元素并保持原顺序。
    void reserve(size_t n)
    {
        // 当前容量已经满足请求时保留原地址，也不缩减堆分配。
        if (n <= cap)
            // 无需迁移，调用者此前取得的元素地址仍然有效。
            return;
        // 通常将容量翻倍，批量预留超过两倍时直接满足请求数量。
        size_t new_cap = n > cap*2 ? n : cap*2;
        // 将槽位数换算为字节分配原始空间，暂不构造空闲槽位。
        T *nd = reinterpret_cast<T*>(new char[sizeof(T)*new_cap]);
        // 按原下标迁移全部有效元素，迁移期间仍从旧地址读取。
        for (size_t i = 0; i < sz; i++)
            // 在新分配中移动构造当前项，保留原列表的排列顺序。
            new (nd + i) T(std::move(data_ptr[i]));
        // 新区元素构造完毕后，再遍历旧区结束原对象的生命周期。
        for (size_t i = 0; i < sz; i++)
            // 移动操作不会自动析构源槽位中的对象。
            data_ptr[i].~T();
        // 首次从内联区迁出时无需释放内存，后续扩容才有旧堆分配。
        if (cap > INLINE)
            // 旧堆空间已没有存活元素，可以按原分配类型释放。
            delete[] reinterpret_cast<char*>(data_ptr);
        // 后续访问改用新基址，扩容前取得的指针和引用不再可用。
        data_ptr = nd;
        // 更新可容纳的元素总数，迁移本身不改变列表长度。
        cap = new_cap;
    }

private:
    // 取得对象内对齐缓冲的槽位起点，实际元素由原地构造产生。
    T *inline_data() { return reinterpret_cast<T*>(inline_store); }

    // Moved-from inline elements must be destroyed explicitly:
    // the source stays alive with sz = 0 and its destructor won't reach them
    // 完成内联列表的移动收尾，让源对象保持可再次使用的空状态。
    void destroy_other(small_vector_t &other)
    {
        // 保留源长度直到所有移出后的内联元素都得到清理。
        for (size_t i = 0; i < other.sz; i++)
            // 只析构源对象中的旧元素，目标中的新元素继续存活。
            other.data_ptr[i].~T();
        // 源对象以后执行 clear 或析构时不会重复处理这些槽位。
        other.sz = 0;
    }

    // 追加遇到满列表时，为新元素和后续追加准备更大的连续空间。
    void grow()
    {
        // 优先申请双倍容量，若仍未越过内联上限则至少多申请一个槽位。
        reserve(cap*2 > INLINE ? cap*2 : INLINE+1);
    }

    // 当前有效区的首地址，指向本对象的内联区或由本列表拥有的堆数组。
    T *data_ptr;
    // 已构造元素的数量，初始为零，也是下次追加使用的槽位下标。
    size_t sz = 0;
    // 当前分配的槽位总数，同时用于判断析构时是否需要归还堆空间。
    size_t cap;
    // 在对象内部按 T 的对齐要求预留 INLINE 个槽位，不预先构造元素。
    alignas(T) char inline_store[INLINE * sizeof(T)];
};
