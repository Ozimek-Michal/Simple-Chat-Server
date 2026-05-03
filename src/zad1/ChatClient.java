/**
 *
 *  @author Ozimek Michał s33994
 *
 */

package zad1;

import java.net.InetSocketAddress;
import java.nio.*;
import java.nio.channels.*;
import java.nio.charset.StandardCharsets;
import java.util.Iterator;

public class ChatClient {
    private final String host;
    private final int port;
    private final String id;
    private SocketChannel channel;

    private Selector pieszy;

    private final StringBuffer chat;
    private volatile boolean isRunning = false;
    private Thread clientThread;

    public ChatClient(String host, int port, String id) {
        this.host = host;
        this.port = port;
        this.id = id;
        this.chat = new StringBuffer();
        this.chat.append("=== ").append(id).append(" chat view\n");
    }

    public void login() {
        try {
            pieszy = Selector.open();
            channel = SocketChannel.open();
            channel.configureBlocking(false);

            channel.register(pieszy, SelectionKey.OP_CONNECT);
            channel.connect(new InetSocketAddress(host, port));

            while (!channel.finishConnect()) {
                pieszy.select();
                Iterator<SelectionKey> keys = pieszy.selectedKeys().iterator();
                while (keys.hasNext()) {
                    SelectionKey key = keys.next();
                    keys.remove();
                    if (key.isConnectable()) {
                        channel.finishConnect();
                    }
                }
            }

            channel.register(pieszy, SelectionKey.OP_READ);
            isRunning = true;

            startClientThread();
            sendmessage("LOGIN:" + id);

        } catch (Exception e) {
            appendError(e);
        }
    }

    public void logout() {
        try {
            sendmessage("LOGOUT");

            if (clientThread != null) {
                clientThread.join();
            }

        } catch (Exception e) {
            appendError(e);
        }
    }
    public void send(String req) {
        sendmessage("MSG:" + req);
    }

    public String getChatView() {
        return chat.toString();
    }

    private void sendmessage(String msg) {
        try {
            String fullMsg = msg + "\n";
            ByteBuffer buffer = ByteBuffer.wrap(fullMsg.getBytes(StandardCharsets.UTF_8));
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
        } catch (Exception e) {
            appendError(e);
        }
    }

    private void startClientThread() {
        clientThread = new Thread(() -> {
            ByteBuffer buffer = ByteBuffer.allocate(1024);
            StringBuilder sb = new StringBuilder();

            while (isRunning && !Thread.currentThread().isInterrupted()) {
                try {
                    if (pieszy.select() == 0) continue;

                    pieszy.selectedKeys().forEach(key -> {
                        if (key.isValid() && key.isReadable()) {
                            try {
                                int bytesRead = channel.read(buffer);
                                if (bytesRead > 0) {
                                    buffer.flip();
                                    sb.append(StandardCharsets.UTF_8.decode(buffer));
                                    buffer.clear();

                                    int newline;
                                    while ((newline = sb.indexOf("\n")) != -1) {
                                        String msg = sb.substring(0, newline).trim();
                                        sb.delete(0, newline + 1);

                                        if (!msg.isEmpty()) {
                                            chat.append(msg).append("\n");
                                        }
                                    }
                                } else if (bytesRead == -1) {
                                    isRunning = false;

                                    if (channel != null) channel.close();
                                    if (pieszy != null) pieszy.close();
                                }
                            } catch (Exception e) {
                                if (isRunning) appendError(e);
                                isRunning = false;
                            }
                        }
                    });

                    pieszy.selectedKeys().clear();

                } catch (Exception e) {
                    if (isRunning) appendError(e);
                    break;
                }
            }
        });
        clientThread.start();
    }

    private void appendError(Exception e) {
        chat.append("*** ").append(e.toString()).append("\n");
    }
}