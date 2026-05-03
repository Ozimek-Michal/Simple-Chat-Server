/**
 *
 *  @author Ozimek Michał s33994
 *
 */

package zad1;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.FutureTask;

public class ChatClientTask extends FutureTask<Void> {
    private final ChatClient client;

    public ChatClientTask(Callable<Void> callable, ChatClient client) {
        super(callable);
        this.client = client;
    }

    public static ChatClientTask create(ChatClient client, List<String> msgs, int wait){
        Callable<Void> callable = () -> {
            try {
                client.login();
                if (wait != 0) Thread.sleep(wait);

                for (String msg : msgs) {
                    client.send(msg);
                    if (wait != 0) Thread.sleep(wait);
                }

                client.logout();
                if (wait != 0) Thread.sleep(wait);

            } catch (Exception e) {
                e.printStackTrace();
            }
            return null;
        };
        return new ChatClientTask(callable, client);
    }

    public ChatClient getClient() {
        return client;
    }
}
