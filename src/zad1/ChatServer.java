/**
 *
 *  @author Ozimek Michał s33994
 *
 */

package zad1;


import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.*;
import java.nio.channels.*;
import java.nio.charset.StandardCharsets;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.*;

public class ChatServer {
    private final String host;
    private final int port;
    private ServerSocketChannel serverSocket;
    private Selector pieszy;
    private final DateTimeFormatter date = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");
    private final Map<SocketChannel, String> clientsMap = new HashMap<>();
    private final Map<SocketChannel, StringBuilder> clientBuffers = new HashMap<>();
    private final List<String> logs = new ArrayList<>();

    private volatile boolean running = false;

    private Thread serverThread;


    public ChatServer(String host, int port) {
        this.host = host;
        this.port = port;
    }

    public void startServer() {
        serverThread = new Thread(() -> {
            try (Selector sel = Selector.open();
                 ServerSocketChannel ssc = ServerSocketChannel.open()) {

                pieszy = sel;
                serverSocket = ssc;
                serverSocket.configureBlocking(false);
                serverSocket.bind(new InetSocketAddress(host, port));
                serverSocket.register(pieszy, SelectionKey.OP_ACCEPT);

                running = true;
                System.out.println("Server started\n");

                handleEverything();

            } catch (IOException e) {
                e.printStackTrace();
            } finally {
                running = false;
            }
        });

        serverThread.start();
    }

    private void handleEverything() throws IOException {
        while (running && !Thread.currentThread().isInterrupted()) {
            pieszy.select();

            if (!running) {
                break;
            }

            pieszy.selectedKeys().forEach(key -> {
                if (key.isValid()) {
                    try {
                        if (key.isAcceptable()) {
                            handleAccept();
                        }
                        if (key.isReadable()) {
                            handleRead(key);
                        }
                    } catch (IOException e) {
                        key.cancel();
                    }
                }
            });

            pieszy.selectedKeys().clear();
        }
    }

    private void handleRead(SelectionKey key) throws IOException {
        SocketChannel client = (SocketChannel) key.channel();
        ByteBuffer buffer = ByteBuffer.allocate(1024);

        int bytesRead;
        try {
            bytesRead = client.read(buffer);
        } catch (IOException e) {
            disconnectClient(client, key);
            return;
        }

        if (bytesRead == -1) {
            disconnectClient(client, key);
            return;
        }

        buffer.flip();
        String receivedData = StandardCharsets.UTF_8.decode(buffer).toString();

        StringBuilder sb = clientBuffers.get(client);
        sb.append(receivedData);

        int newline;
        while ((newline = sb.indexOf("\n")) != -1) {
            String fullMessage = sb.substring(0, newline).trim();
            sb.delete(0, newline + 1);

            if (!fullMessage.isEmpty()) {
                processMessage(client, fullMessage);
            }
        }
    }

    private void handleAccept() throws IOException {
        try {
            SocketChannel client;
            while ((client = serverSocket.accept()) != null) {

                client.configureBlocking(false);
                client.register(pieszy, SelectionKey.OP_READ);

                clientBuffers.put(client, new StringBuilder());
            }
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    private void processMessage(SocketChannel client, String req) throws IOException {
        String broadcastMsg = "";
        boolean shouldDisconnect = false;

        if (req.startsWith("LOGIN:")) {
            String id = req.substring(6);
            clientsMap.put(client, id);
            broadcastMsg = id + " logged in";
        } else if (req.equals("LOGOUT")) {
            String id = clientsMap.get(client);
            broadcastMsg = id + " logged out";
            shouldDisconnect = true;
        } else if (req.startsWith("MSG:")) {
            String id = clientsMap.get(client);
            String text = req.substring(4);
            broadcastMsg = id + ": " + text;
        }

        if (!broadcastMsg.isEmpty()) {
            String logEntry = LocalTime.now().format(date) + " " + broadcastMsg;

            synchronized (logs) {
                logs.add(logEntry);
            }

            broadcastToAll(broadcastMsg + "\n");
        }

        if (shouldDisconnect) {
            disconnectClient(client, client.keyFor(pieszy));
        }
    }

    private void broadcastToAll(String msg) throws IOException {
        ByteBuffer buffer = ByteBuffer.wrap(msg.getBytes(StandardCharsets.UTF_8));
        for (SelectionKey key : pieszy.keys()) {
            if (key.isValid() && key.channel() instanceof SocketChannel target) {

                if (clientsMap.containsKey(target)) {
                    buffer.rewind();
                    target.write(buffer);
                }
            }
        }
    }

    private void disconnectClient(SocketChannel client, SelectionKey key) {
        if (client != null) {
            clientsMap.remove(client);
            clientBuffers.remove(client);
            if (key != null) key.cancel();
            try {
                client.close();
            } catch (IOException ignore) {
            }
        }
    }

    public void stopServer() {
        running = false;
        System.out.println("Server stopped");

        if (pieszy != null) {
            pieszy.wakeup();
        }

        if (serverThread != null) {
            serverThread.interrupt();
        }

        try {
            if (serverSocket != null) serverSocket.close();
            if (pieszy != null) pieszy.close();
        } catch (IOException ignored) {
        }
    }

    public String getServerLog() {
        synchronized (logs) {
            return String.join("\n", logs) + '\n';
        }
    }
}
