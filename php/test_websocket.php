<?php
declare(strict_types=1);

/**
 * End-to-end two-node WebSocket test.
 *
 * This script expects `websocket_server.php` to already be running on localhost:8080.
 */

function connectWebSocket(string $host, int $port, string $path = "/")
{
    $socket = @stream_socket_client("tcp://{$host}:{$port}", $errno, $errstr, 5);
    if ($socket === false) {
        throw new RuntimeException("Unable to connect to ws://{$host}:{$port} ({$errstr})");
    }

    stream_set_timeout($socket, 3);

    $key = base64_encode(random_bytes(16));
    $headers = "GET {$path} HTTP/1.1\r\n"
        . "Host: {$host}:{$port}\r\n"
        . "Upgrade: websocket\r\n"
        . "Connection: Upgrade\r\n"
        . "Sec-WebSocket-Key: {$key}\r\n"
        . "Sec-WebSocket-Version: 13\r\n\r\n";

    fwrite($socket, $headers);
    $response = fread($socket, 4096);
    if (strpos($response, "101 Switching Protocols") === false) {
        throw new RuntimeException("Handshake failed: " . trim($response));
    }

    return $socket;
}

function encodeClientFrame(string $payload): string
{
    $len = strlen($payload);
    $mask = random_bytes(4);
    $header = chr(0x81);

    if ($len <= 125) {
        $header .= chr(0x80 | $len);
    } elseif ($len <= 65535) {
        $header .= chr(0x80 | 126) . pack("n", $len);
    } else {
        $header .= chr(0x80 | 127) . pack("NN", 0, $len);
    }

    $maskedPayload = "";
    for ($i = 0; $i < $len; $i++) {
        $maskedPayload .= $payload[$i] ^ $mask[$i % 4];
    }

    return $header . $mask . $maskedPayload;
}

function decodeServerFrame($socket): ?string
{
    $header = fread($socket, 2);
    if ($header === false || strlen($header) < 2) {
        return null;
    }

    $b1 = ord($header[0]);
    $b2 = ord($header[1]);
    $opcode = $b1 & 0x0F;
    $len = $b2 & 0x7F;

    if ($len === 126) {
        $ext = fread($socket, 2);
        if ($ext === false || strlen($ext) < 2) {
            return null;
        }
        $len = unpack("n", $ext)[1];
    } elseif ($len === 127) {
        $ext = fread($socket, 8);
        if ($ext === false || strlen($ext) < 8) {
            return null;
        }
        $parts = unpack("N2", $ext);
        $len = ($parts[1] << 32) + $parts[2];
    }

    if (($b2 & 0x80) === 0x80) {
        $mask = fread($socket, 4);
        if ($mask === false || strlen($mask) < 4) {
            return null;
        }
    }

    $payload = "";
    while (strlen($payload) < $len) {
        $chunk = fread($socket, $len - strlen($payload));
        if ($chunk === false || $chunk === "") {
            break;
        }
        $payload .= $chunk;
    }

    if ($opcode === 0x8) {
        return null;
    }

    return $payload;
}

function sendJson($socket, array $payload): void
{
    fwrite($socket, encodeClientFrame(json_encode($payload, JSON_UNESCAPED_SLASHES)));
}

function recvJson($socket): ?array
{
    $msg = decodeServerFrame($socket);
    if ($msg === null) {
        return null;
    }
    $json = json_decode($msg, true);
    return is_array($json) ? $json : null;
}

echo "=== WebSocket Two-Node Test ===\n\n";

try {
    $a = connectWebSocket("127.0.0.1", 8080);
    $b = connectWebSocket("127.0.0.1", 8080);
    echo "1) Two clients connected to server: PASS\n";

    recvJson($a); // connected event
    recvJson($b); // connected event

    sendJson($a, ["type" => "join", "node" => "node-a", "peer" => "node-b"]);
    sendJson($b, ["type" => "join", "node" => "node-b", "peer" => "node-a"]);

    $joinA = recvJson($a);
    $joinB = recvJson($b);
    if (($joinA["type"] ?? "") !== "joined" || ($joinB["type"] ?? "") !== "joined") {
        throw new RuntimeException("Join step failed.");
    }
    echo "2) Both nodes joined successfully: PASS\n";

    $payload = "hello-from-node-a";
    sendJson($a, [
        "type" => "message",
        "to" => "node-b",
        "payload" => $payload
    ]);

    $receivedB = recvJson($b);
    $deliveryAck = recvJson($a);

    $isDelivered =
        ($receivedB["type"] ?? "") === "message" &&
        ($receivedB["from"] ?? "") === "node-a" &&
        ($receivedB["payload"] ?? "") === $payload &&
        ($deliveryAck["type"] ?? "") === "delivered";

    if (!$isDelivered) {
        throw new RuntimeException("Message delivery verification failed.");
    }

    echo "3) Message relayed node-a -> node-b: PASS\n";
    echo "\nSUCCESS: WebSocket server works for two nodes.\n";

    fclose($a);
    fclose($b);
    exit(0);
} catch (Throwable $e) {
    fwrite(STDERR, "FAILED: " . $e->getMessage() . "\n");
    exit(1);
}
