
<?php

return [
    'redis' => [
        'host' => '127.0.0.1',
        'port' => 6379,
        'password' => '',
        'database' => 0,
        'timeout' => 3,
    ],

    // 每个榜单人数
    'max_count' => 100,

    // 排名检测间隔，毫秒
    'check_interval' => 3000,

    // 分布式锁有效期，秒
    'lock_expire' => 10,

    // WebSocket
    'websocket' => [
        'host' => '0.0.0.0',
        'port' => 9501,
        'worker_num' => 4,
        'max_connection' => 1000,
    ],

    // 演示用认证密钥，生产环境必须替换
    'auth_secret' => '0123456789',
];
