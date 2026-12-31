// Copyright (c) Vitaliy Filippov, 2019+
// License: MIT

// 递归固定对象字段的输出顺序，让监视器按放置内容比较配置摘要。
function stableStringify(obj, opts)
{
    // 监视器只传放置配置，缺省时使用紧凑输出和默认键排序。
    if (!opts)
        opts = {};
    // 允许调用者直接把比较函数作为第二个参数传入。
    if (typeof opts === 'function')
        // 统一成选项对象，后续各层使用同一套比较规则。
        opts = { cmp: opts };
    // 空缩进串使输出不含额外换行和分隔空格。
    let space = opts.space || '';
    // 数值表示每深入一层增加的空格数，字符串则直接作为缩进单位。
    if (typeof space === 'number')
        // 将宽度展开成可按递归深度重复的空格串。
        space = Array(space+1).join(' ');
    // 只有布尔真才允许用标记代替检测到的循环引用。
    const cycles = (typeof opts.cycles === 'boolean') ? opts.cycles : false;
    // 自定义比较器需要键和值，先把它适配到只接收键名的排序接口。
    const cmp = opts.cmp && (function (f)
    {
        // 为当前层对象绑定取值来源，嵌套对象会各自生成比较函数。
        return function (node)
        {
            // 排序每次给出两个键名，通过当前对象补齐对应值。
            return function (a, b)
            {
                // 两侧都保留原始值，调用者可按值排序或用键名打破平局。
                let aobj = { key: a, value: node[a] };
                let bobj = { key: b, value: node[b] };
                // 比较结果直接决定两个字段在输出中的先后次序。
                return f(aobj, bobj);
            };
        };
    })(opts.cmp);
    // 每次顶层调用独立记录当前路径中尚未展开完的非数组对象。
    const seen = new Map();
    // 从根节点同步递归，向上一层返回当前节点的 JSON 文本或无输出标记。
    return (function stringify (parent, key, node, level)
    {
        // 根层深度为零，开启缩进后按当前深度生成换行及对齐前缀。
        const indent = space ? ('\n' + new Array(level + 1).join(space)) : '';
        // 仅在缩进模式下给字段名和值之间的冒号补空格。
        const colonSeparator = space ? ': ' : ':';
        // 未定义值没有独立的 JSON 表示，交给外层容器决定如何保留位置。
        if (node === undefined)
        {
            // 根值未定义时也直接返回 undefined。
            return;
        }
        // null 虽被 JavaScript 归为对象，在 JSON 中仍按单个值编码。
        if (typeof node !== 'object' || node === null)
        {
            // 复用原生编码的字符串转义及数值规则，编码异常直接传给调用者。
            return JSON.stringify(node);
        }
        // 数组保留位置顺序并直接递归，不经过下方针对对象的循环检测。
        if (node instanceof Array)
        {
            // 单独收集本层各位置的编码结果，避免改变输入数组。
            const out = [];
            // 按下标逐个访问直到原数组末尾，稀疏数组的空位也占一个位置。
            for (let i = 0; i < node.length; i++)
            {
                // 子项没有编码结果时补 JSON 的 null，防止后续元素的下标前移。
                const item = stringify(node, i, node[i], level+1) || JSON.stringify(null);
                // 元素比数组闭括号多缩进一层，紧凑模式只追加元素文本。
                out.push(indent + space + item);
            }
            // 按原有顺序连接所有位置，返回完整数组文本。
            return '[' + out.join(',') + indent + ']';
        }
        else
        {
            // 再次遇到尚未完成的同一对象，说明当前递归路径绕回了祖先。
            if (seen.has(node))
            {
                // 允许循环时只替换这一次回指，外层其余字段仍继续编码。
                if (cycles)
                    // 输出带引号的字符串标记，不再沿该引用向下展开。
                    return JSON.stringify('__cycle__');
                // 默认立即中止整次序列化，调用者拿不到部分配置文本。
                throw new TypeError('Converting circular structure to JSON');
            }
            else
                // 先登记对象再访问字段，子节点才能识别指向本层的回指。
                seen.set(node, true);
            // 只排序自有可枚举字符串键，默认按字符串顺序排列，不按数字大小排列。
            const keys = Object.keys(node).sort(cmp && cmp(node));
            // 本层只收集能够写入 JSON 的字段。
            const out = [];
            // 按排好的键序递归编码各字段，使插入顺序不影响默认输出。
            for (let i = 0; i < keys.length; i++)
            {
                // 用排序后的键回到原对象取值，保持键值配对。
                const key = keys[i];
                // 嵌套值继续应用相同的排序规则，缩进深度增加一层。
                const value = stringify(node, key, node[key], level+1);
                // 检查的是编码后的文本，原值为零、假或空字符串时仍有可写文本。
                if (!value)
                    // 对象中没有编码结果的字段整体省略，不像数组那样补位。
                    continue;
                // 字段名也按 JSON 字符串转义，值已由递归编码，无需再次加引号。
                const keyValue = JSON.stringify(key)
                    + colonSeparator
                    + value;
                // 按已确定的顺序追加完整键值对，跳过的字段不会留下多余逗号。
                out.push(indent + space + keyValue);
            }
            // 离开当前路径后撤销登记，兄弟字段共享同一对象时仍可正常展开。
            seen.delete(node);
            // 连接本层有效字段，把完整对象文本交回父层或摘要计算方。
            return '{' + out.join(',') + indent + '}';
        }
    // 用空键包装根值并从深度零开始，最终返回根节点的编码结果。
    })({ '': obj }, '', obj, 0);
}

// 监视器在首次计算和事务冲突后复查时共用这个序列化入口。
module.exports = stableStringify;
