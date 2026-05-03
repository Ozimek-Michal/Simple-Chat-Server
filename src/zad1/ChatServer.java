/**
 *
 *  @author Ozimek Michał s33994
 *
 */

package zad1;


import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class ChatServer {
    private String host;
    private int port;
    private ServerSocketChannel serverSocket;
    private Selector pieszy;
    private final DateTimeFormatter date = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");
    private final Map<SocketChannel, String> clientsMap = new HashMap<>();
    private final Map<SocketChannel, StringBuilder> clientBuffers = new HashMap<>();
    private final List<String> logs = new ArrayList<>();

    private boolean running = false;

    private Thread serverThread;


    public ChatServer(String host, int port) {
        this.host = host;
        this.port = port;
    }

    public void startServer() {
        serverThread = new Thread(()->{
            try (Selector sel = Selector.open();
                 ServerSocketChannel ssc = ServerSocketChannel.open()){
                pieszy = sel;
                serverSocket = ssc;
                serverSocket.configureBlocking(false);
                serverSocket.bind(new InetSocketAddress(host, port));
                serverSocket.register(pieszy, SelectionKey.OP_ACCEPT);

                running = true;
                System.out.println("Server started");
                handleEverything();

            }catch (IOException e){
                throw new RuntimeException(e);
            }finally {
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
                            handleAccept(key);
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

        int newlineIdx;
        while ((newlineIdx = sb.indexOf("\n")) != -1) {
            String fullMessage = sb.substring(0, newlineIdx).trim();
            sb.delete(0, newlineIdx + 1);

            if (!fullMessage.isEmpty()) {
                processMessage(client, fullMessage);
            }
        }
    }

    private void handleAccept(SelectionKey key) throws IOException {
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

        if (req.startsWith("LOGIN:")) {
            String id = req.substring(6);
            clientsMap.put(client, id);
            broadcastMsg = id + " logged in";
        } else if (req.equals("LOGOUT")) {
            String id = clientsMap.get(client);
            broadcastMsg = id + " logged out";
            disconnectClient(client, client.keyFor(pieszy));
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
    }

    private void broadcastToAll(String msg) throws IOException {
        ByteBuffer buffer = ByteBuffer.wrap(msg.getBytes(StandardCharsets.UTF_8));
        for (SelectionKey key : pieszy.keys()) {
            if (key.isValid() && key.channel() instanceof SocketChannel) {
                SocketChannel target = (SocketChannel) key.channel();
                buffer.rewind();
                target.write(buffer);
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
            } catch (IOException e) {
            }
        }
    }

    public void stopServer(){
        running = false;
        System.out.println("Server stopped");
        if (serverThread != null) {
            serverThread.interrupt();
        }
    }

    public String getServerLog() {
        synchronized (logs) {
            return String.join("\n", logs);
        }
    }
}
