// 通过 bindings 定位并加载原生扩展，将注册的构造函数和常量直接导出给 JS 调用者。
module.exports = require('bindings')('addon.node');
