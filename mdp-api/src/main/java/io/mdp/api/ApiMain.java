package io.mdp.api;

import java.net.URI;
import java.nio.file.Path;
import java.util.Arrays;

/**
 * Launcher.
 * <pre>
 *   mdp-api &lt;config.properties&gt;                    run the API
 *   mdp-api client &lt;ws-url&gt; &lt;symbol&gt;...          demo client; token from the MDP_API_TOKEN variable
 *   mdp-api hash                                  hash of MDP_API_TOKEN, for the entitlement file
 * </pre>
 */
public final class ApiMain
{
    private ApiMain()
    {
    }

    public static void main(final String[] args) throws Exception
    {
        if (args.length == 0 || "client".equals(args[0]) && args.length < 3)
        {
            System.err.println("usage: mdp-api <config.properties> | client <ws-url> <symbol>... | hash");
            System.exit(2);
        }
        switch (args[0])
        {
            case "client" -> ApiClient.demo(URI.create(args[1]), token(), Arrays.asList(args).subList(2, args.length));
            case "hash" -> System.out.println(Entitlements.sha256(token()));
            default ->
            {
                final ApiServer server = ApiServer.start(ApiConfig.load(Path.of(args[0])));
                final Thread hook = new Thread(server::close, "api-shutdown");
                Runtime.getRuntime().addShutdownHook(hook);
                server.awaitTermination();
                // Reached on shutdown, where exit waits for the hook, or when the media driver is gone: the
                // process holds no state, so it stops and leaves restarting to whatever supervises it.
                System.exit(1);
            }
        }
    }

    /** From the environment, so it does not show up in process listings or shell history of arguments. */
    private static String token()
    {
        final String token = System.getenv("MDP_API_TOKEN");
        if (null == token || token.isBlank())
        {
            System.err.println("set MDP_API_TOKEN");
            System.exit(2);
        }
        return token;
    }
}
