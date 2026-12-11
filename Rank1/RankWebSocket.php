
<?php

require_once __DIR__ . '/RedisManager.php';
require_once __DIR__ . '/RankManager.php';
require_once __DIR__ . '/RankWatcher.php';

class RankWebSocket
{
    private Swoole\WebSocket\Server $server;

    private Swoole\Table $uidTable;

    private Swoole\Table $fdTable;

    private string $authSecret;

    public function start(): void
    {
        $config = require __DIR__ . '/config.php';

        $this->authSecret = $config['auth_secret'];

        $maxConnection = $config['websocket']['max_connection'];

        // UID -> FD
        $this->uidTable = new Swoole\Table($maxConnection);
        $this->uidTable->column('fd',Swoole\Table::TYPE_INT);
        $this->uidTable->column('wid', Swoole\Table::TYPE_INT);  // 新增一列
        $this->uidTable->create();

        // FD -> UID
        $this->fdTable = new Swoole\Table($maxConnection);
        $this->fdTable->column('uid',Swoole\Table::TYPE_STRING,32);
        $this->fdTable->create();

        $this->server = new Swoole\WebSocket\Server(
            $config['websocket']['host'],
            $config['websocket']['port']
        );

        $this->server->set([
            'worker_num' => $config['websocket']['worker_num'],

            'max_connection' => $maxConnection,

            'heartbeat_check_interval' => 30,

            'heartbeat_idle_time' => 60,

            'open_websocket_protocol' => true,
            'open_websocket_ping_frame' => true, // 开启自动处理Ping帧

        ]);

        // 连接建立
        $this->server->on('open', function ($server, $request) {

            // 暂不绑定UID
            // 必须经过Token验证才能登录
        });

        // 收到消息
        $this->server->on('message', function ($server, $frame) {

            $this->onMessage($server, $frame);
        });

        // 连接关闭
        $this->server->on('close', function ($server, $fd) {

            $this->onClose($fd);
        });

        // Worker启动
        $this->server->on(
            'workerStart',
            function ($server, $workerId) use ($config) {

                // echo 'workerStart'.PHP_EOL;
                // 只有Worker 0执行排行榜检测
                if ($workerId !== 0) {
                    return;
                }

                $rankManager = new RankManager();

                $watcher = new RankWatcher(
                    $rankManager,

                    function ($uid, $data) use ($server) {

                        // $this->pushToUser(
                        //     $server,
                        //     (string)$uid,
                        //     $data
                        // );

                        $row = $this->uidTable->get((string)$uid);
                        if (!$row) {
                            return;
                        }

                        $payload = json_encode([
                            'uid'  => (string)$uid,
                            'data' => $data,
                        ], JSON_UNESCAPED_UNICODE);
                        
                        $wid = $row['wid'];

                        $server->sendMessage($payload, $wid);
                    }
                );

                // 每3秒执行一次
                Swoole\Timer::tick(
                    $config['check_interval'],
                    function () use ($watcher) {

                        try {
                            // echo 'Timer check'.PHP_EOL;
                            $watcher->check();

                        } catch (Throwable $e) {

                            error_log(
                                '[RankWatcher] ' . $e->getMessage()
                            );
                        }
                    }
                );
            }
        );
        $this->server->on('pipeMessage', function ($server, int $src_worker_id, $data) {
            $payload = json_decode($data, true);
            if (!is_array($payload) || !isset($payload['uid'], $payload['data'])) {
                return;
            }
            $this->pushToUser($server, (string)$payload['uid'], $payload['data']);
        });

        $this->server->start();
    }

    /**
     * 消息处理
     */
    private function onMessage($server, $frame): void
    {
        $data = json_decode($frame->data, true);

        if (!is_array($data)) {
            return;
        }

        echo $frame->data.PHP_EOL;

        if (($data['type'] ?? '') === 'login') {

            $this->login(
                $server,
                $frame->fd,
                $data
            );
            return;
        }

        $fdKey = (string)$frame->fd;
        $row = $this->fdTable->get($fdKey);

        if (!$row) {
            $server->push($frame->fd, json_encode([
            'type' => 'not login'
        ], JSON_UNESCAPED_UNICODE));
            $server->close($frame->fd);
            return;
        }

        $uid = $row['uid'];

        $score = (int)$data['score'];

        echo 'uid='.$uid.PHP_EOL;

        $rankManager = new RankManager();
        if (($data['type'] ?? '') === 'join') {
            $rankManager->join($uid, $score);
        }

        if (($data['type'] ?? '') === 'update') {
            $rankManager->updateScore($uid, $score);
        }
    }

    /**
     * 用户登录
     */
    private function login($server, int $fd, array $data): void
    {
        $uid = (string)($data['uid'] ?? '');

        $token = (string)($data['token'] ?? '');

        if (!preg_match('/^[0-9]{1,20}$/', $uid)) {
            return;
        }

        // if ($token === '') {
        //     return;
        // }

        // // 演示认证：
        // // Token = HMAC-SHA256(uid, auth_secret)
        // // 正式环境建议接入游戏已有登录Token验证体系
        // $expectedToken = hash_hmac(
        //     'sha256',
        //     $uid,
        //     $this->authSecret
        // );

        // echo $uid.' => '.$expectedToken.PHP_EOL;

        // if (!hash_equals($expectedToken, $token)) {

        //     $server->push($fd, json_encode([
        //         'type' => 'login_failed',
        //         'message' => 'invalid token'
        //     ]));

        //     $server->close($fd);

        //     return;
        // }

        // 同一UID是否已经有连接
        $old = $this->uidTable->get($uid);

        // 先绑定新连接
        $this->uidTable->set($uid, [
            'fd' => $fd,
            'wid' => $server->worker_id,   // 当前进程编号，即该连接的归属 Worker
        ]);

        $this->fdTable->set((string)$fd, [
            'uid' => $uid
        ]);

        // 再关闭旧连接
        if ($old && $old['fd'] !== $fd) {

            $server->close($old['fd']);
        }

        $server->push($fd, json_encode([
            'type' => 'login_success',
            'uid' => $uid,
            'fd' => $fd,
        ], JSON_UNESCAPED_UNICODE));
    }

    /**
     * 连接断开
     */
    private function onClose(int $fd): void
    {
        $fdKey = (string)$fd;

        $row = $this->fdTable->get($fdKey);

        if (!$row) {
            return;
        }

        $uid = $row['uid'];

        // 只有当前UID绑定的FD才允许删除
        // 防止旧FD关闭时误删新FD
        $current = $this->uidTable->get($uid);

        if ($current && $current['fd'] === $fd) {

            $this->uidTable->del($uid);
        }

        $this->fdTable->del($fdKey);
    }

    /**
     * 推送消息
     */
    private function pushToUser(
        $server,
        string $uid,
        array $data
    ): bool {

        $row = $this->uidTable->get($uid);

        if (!$row) {
            echo 'pushCallback uid not found uid =>'.$uid.PHP_EOL;
            return false;
        }

        $fd = $row['fd'];

        echo 'pushCallback uid '.$uid.'=>'.$fd.PHP_EOL;

        if (!$server->isEstablished($fd)) {
            echo 'pushCallback isEstablished'.$fd.PHP_EOL;
            return false;
        }

        return $server->push(
            $fd,
            json_encode(
                $data,
                JSON_UNESCAPED_UNICODE
            )
        );
    }
}
