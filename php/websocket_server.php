<?php
/**
 * Self-contained WebSocket relay server (no external dependencies).
 *
 * Protocol:
 * - {"type":"join","node":"node-a","peer":"node-b"}
 * - {"type":"message","to":"node-b","payload":"hello"}
 * - {"type":"ping"}
 */

declare(strict_types=1);

final class WebSocketRelayServer
{
    private $server;
    /** @var array<int, resource> */
    private array $clients = [];
    /** @var array<int, bool> */
    private array $handshaken = [];
    /** @var array<int, string> */
    private array $buffers = [];
    /** @var array<int, string> */
    private array $nodeBySocket = [];
    /** @var array<string, int> */
    private array $socketByNode = [];
    private string $logFile;

    public function __construct(string $host = "0.0.0.0", int $port = 8080)
    {
        $address = "tcp://{$host}:{$port}";
        $this->server = @stream_socket_server($address, $errno, $errstr);
        if ($this->server === false) {
            throw new RuntimeException("Cannot start server on {$address}: {$errstr} ({$errno})");
        }
        stream_set_blocking($this->server, false);
        $this->logFile = __DIR__ . "/websocket_server.log";
        $this->log("Server started on ws://{$host}:{$port}");
    }

    public function run(): void
    {
        while (true) {
            $read = [$this->server];
            foreach ($this->clients as $client) {
                $read[] = $client;
            }

            $write = null;
            $except = null;
            if (@stream_select($read, $write, $except, 1) === false) {
                continue;
            }

            foreach ($read as $socket) {
                if ($socket === $this->server) {
                    $this->acceptClient();
                    continue;
                }

                $socketId = (int) $socket;
                $data = @fread($socket, 8192);

                if ($data === "" || $data === false) {
                    if (feof($socket)) {
                        $this->disconnect($socketId, "client disconnected");
                    }
                    continue;
                }

                if (!isset($this->handshaken[$socketId])) {
                    $this->performHandshake($socketId, $data);
                    continue;
                }

                $messages = $this->decodeFrames($data);
                foreach ($messages as $message) {
                    $this->handleMessage($socketId, $message);
                }
            }
        }
    }

    private function acceptClient(): void
    {
        $client = @stream_socket_accept($this->server, 0);
        if ($client === false) {
            return;
        }
        stream_set_blocking($client, false);
        $socketId = (int) $client;
        $this->clients[$socketId] = $client;
        $this->buffers[$socketId] = "";
        $this->log("Client connected: #{$socketId}");
    }

    private function performHandshake(int $socketId, string $data): void
    {
        $this->buffers[$socketId] .= $data;
        if (strpos($this->buffers[$socketId], "\r\n\r\n") === false) {
            return;
        }

        if (!preg_match('/Sec-WebSocket-Key:\s*(.+)\r\n/i', $this->buffers[$socketId], $matches)) {
            $this->disconnect($socketId, "invalid handshake");
            return;
        }

        $clientKey = trim($matches[1]);
        $acceptKey = base64_encode(
            sha1($clientKey . "258EAFA5-E914-47DA-95CA-C5AB0DC85B11", true)
        );

        $upgrade = "HTTP/1.1 101 Switching Protocols\r\n"
            . "Upgrade: websocket\r\n"
            . "Connection: Upgrade\r\n"
            . "Sec-WebSocket-Accept: {$acceptKey}\r\n\r\n";

        @fwrite($this->clients[$socketId], $upgrade);
        $this->handshaken[$socketId] = true;
        $this->buffers[$socketId] = "";
        $this->sendJson($socketId, ["type" => "connected", "socketId" => $socketId]);
        $this->log("Handshake complete: #{$socketId}");
    }

    private function handleMessage(int $socketId, string $message): void
    {
        $decoded = json_decode($message, true);
        if (!is_array($decoded) || !isset($decoded["type"])) {
            $this->sendJson($socketId, ["type" => "error", "message" => "Invalid JSON message"]);
            return;
        }

        $type = (string) $decoded["type"];
        if ($type === "join") {
            $node = (string) ($decoded["node"] ?? "");
            if ($node === "") {
                $this->sendJson($socketId, ["type" => "error", "message" => "Missing node"]);
                return;
            }

            $this->registerNode($socketId, $node);
            $this->sendJson($socketId, ["type" => "joined", "node" => $node]);
            return;
        }

        if ($type === "message") {
            $fromNode = $this->nodeBySocket[$socketId] ?? "";
            $toNode = (string) ($decoded["to"] ?? "");
            $payload = $decoded["payload"] ?? null;

            if ($fromNode === "") {
                $this->sendJson($socketId, ["type" => "error", "message" => "Join first"]);
                return;
            }

            if ($toNode === "" || !isset($this->socketByNode[$toNode])) {
                $this->sendJson($socketId, ["type" => "error", "message" => "Target node not connected"]);
                return;
            }

            $targetSocketId = $this->socketByNode[$toNode];
            $this->sendJson($targetSocketId, [
                "type" => "message",
                "from" => $fromNode,
                "payload" => $payload,
                "timestamp" => time()
            ]);

            $this->sendJson($socketId, [
                "type" => "delivered",
                "to" => $toNode,
                "timestamp" => time()
            ]);
            return;
        }

        if ($type === "ping") {
            $this->sendJson($socketId, ["type" => "pong", "timestamp" => time()]);
            return;
        }

        $this->sendJson($socketId, ["type" => "error", "message" => "Unknown message type"]);
    }

    private function registerNode(int $socketId, string $node): void
    {
        if (isset($this->socketByNode[$node])) {
            $oldSocket = $this->socketByNode[$node];
            if ($oldSocket !== $socketId) {
                $this->disconnect($oldSocket, "duplicate node reconnected: {$node}");
            }
        }

        if (isset($this->nodeBySocket[$socketId])) {
            unset($this->socketByNode[$this->nodeBySocket[$socketId]]);
        }

        $this->nodeBySocket[$socketId] = $node;
        $this->socketByNode[$node] = $socketId;
        $this->log("Node registered: {$node} on #{$socketId}");
    }

    private function decodeFrames(string $buffer): array
    {
        $messages = [];
        $offset = 0;
        $length = strlen($buffer);

        while ($offset + 2 <= $length) {
            $b1 = ord($buffer[$offset]);
            $b2 = ord($buffer[$offset + 1]);
            $masked = ($b2 & 0x80) === 0x80;
            $payloadLen = $b2 & 0x7F;
            $headerLen = 2;

            if ($payloadLen === 126) {
                if ($offset + 4 > $length) {
                    break;
                }
                $payloadLen = unpack("n", substr($buffer, $offset + 2, 2))[1];
                $headerLen = 4;
            } elseif ($payloadLen === 127) {
                if ($offset + 10 > $length) {
                    break;
                }
                $parts = unpack("N2", substr($buffer, $offset + 2, 8));
                $payloadLen = ($parts[1] << 32) + $parts[2];
                $headerLen = 10;
            }

            $maskLen = $masked ? 4 : 0;
            $frameLen = $headerLen + $maskLen + $payloadLen;
            if ($offset + $frameLen > $length) {
                break;
            }

            $payloadOffset = $offset + $headerLen + $maskLen;
            $payload = substr($buffer, $payloadOffset, $payloadLen);

            if ($masked) {
                $mask = substr($buffer, $offset + $headerLen, 4);
                $decoded = "";
                for ($i = 0; $i < $payloadLen; $i++) {
                    $decoded .= $payload[$i] ^ $mask[$i % 4];
                }
                $payload = $decoded;
            }

            $opcode = $b1 & 0x0F;
            if ($opcode === 0x8) {
                break;
            }
            if ($opcode === 0x1) {
                $messages[] = $payload;
            }

            $offset += $frameLen;
        }

        return $messages;
    }

    private function sendJson(int $socketId, array $payload): void
    {
        if (!isset($this->clients[$socketId])) {
            return;
        }
        $json = json_encode($payload, JSON_UNESCAPED_SLASHES);
        if ($json === false) {
            return;
        }
        $this->sendFrame($socketId, $json);
    }

    private function sendFrame(int $socketId, string $payload): void
    {
        $len = strlen($payload);
        $header = chr(0x81);
        if ($len <= 125) {
            $header .= chr($len);
        } elseif ($len <= 65535) {
            $header .= chr(126) . pack("n", $len);
        } else {
            $header .= chr(127) . pack("NN", 0, $len);
        }
        @fwrite($this->clients[$socketId], $header . $payload);
    }

    private function disconnect(int $socketId, string $reason): void
    {
        if (isset($this->nodeBySocket[$socketId])) {
            $node = $this->nodeBySocket[$socketId];
            unset($this->socketByNode[$node], $this->nodeBySocket[$socketId]);
        }

        if (isset($this->clients[$socketId])) {
            @fclose($this->clients[$socketId]);
        }

        unset($this->clients[$socketId], $this->handshaken[$socketId], $this->buffers[$socketId]);
        $this->log("Client #{$socketId} disconnected ({$reason})");
    }

    private function log(string $message): void
    {
        $line = "[" . date("Y-m-d H:i:s") . "] {$message}" . PHP_EOL;
        echo $line;
        @file_put_contents($this->logFile, $line, FILE_APPEND);
    }
}

if (PHP_SAPI !== "cli") {
    http_response_code(403);
    echo "Run this file from CLI.";
    exit(1);
}

$host = $argv[1] ?? "0.0.0.0";
$port = isset($argv[2]) ? (int) $argv[2] : 8080;

try {
    $server = new WebSocketRelayServer($host, $port);
    $server->run();
} catch (Throwable $e) {
    fwrite(STDERR, "Fatal error: " . $e->getMessage() . PHP_EOL);
    exit(1);
}
