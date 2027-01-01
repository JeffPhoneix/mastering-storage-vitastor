# Vitastor 阅读资料

静态走读基线为 [77c4def47d](https://github.com/JeffPhoneix/mastering-storage-vitastor/tree/77c4def47d8c2c083a71be3fe881723ab08f67bb)。源码链接指向本阅读分支，点击图片可放大。

[系统交互](../reading-code-guides/images/00.svg) · [独立组件图目录](../reading-code-guides/architecture.md#roles) · [分层总览](../reading-code-guides/images/layers.svg) · [源码判断索引](../reading-code-guides/architecture.md#questions) · [对象寿命](../reading-code-guides/classes.md)

**Monitor 负责决定布局，客户端负责算地址，OSD 负责把一次对象操作执行完。** 客户端与 OSD 通过各自的状态客户端接收配置。即使二者都能连到 etcd，也不能假定它们同时采用同一版布局。

覆盖 17 章中的 12 类角色。复用现有模块入口与源码摘录。角色按职责划分，可选路径以源码注册与配置为准。未运行服务、构建项目或推断生产环境状态。修改源码后先校验导读目录的 `source_refs.json`，再检查关联图与文中的判断。
