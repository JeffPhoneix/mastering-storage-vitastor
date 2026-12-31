#!/usr/bin/node

// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

// 引入负责选主、订阅集群变化和重算 PG 布局的监视器。
const Mon = require('./mon.js');

// 单独保存命令行覆盖项，后续重载集群配置时仍以这些值为准。
const options = {};

// 跳过 Node 和入口文件路径，从第一个用户参数开始扫描。
for (let i = 2; i < process.argv.length; i++)
{
    if (process.argv[i] === '-h' || process.argv[i] === '--help')
    {
        console.error('USAGE: '+process.argv[0]+' '+process.argv[1]+' [--verbose 1]'+
            ' [--etcd_address "http://127.0.0.1:2379,..."] [--config_path /etc/vitastor/vitastor.conf]'+
            ' [--etcd_prefix "/vitastor"] [--etcd_start_timeout 5]');
        process.exit();
    }
    // 除帮助选项外，只把双横线开头的参数当作配置名。
    else if (process.argv[i].substr(0, 2) == '--')
    {
        // 去掉双横线并原样取下一个参数，重复指定时覆盖先前的值。
        options[process.argv[i].substr(2)] = process.argv[i+1];
        // 参数值已被消费，下一轮从后续配置名开始。
        i++;
    }
}

// 交给常驻启动器管理实例，启动器自身的初始化错误在入口记录。
Mon.run_forever(options).catch(console.error);
