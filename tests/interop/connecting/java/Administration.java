import com.azure.core.util.UrlBuilder;
import com.azure.messaging.servicebus.administration.ServiceBusAdministrationClientBuilder;

public final class Administration {
    private static final String CONNECTION_STRING =
        "Endpoint=sb://localhost:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

    public static void main(String[] args) {
        var administration = new ServiceBusAdministrationClientBuilder()
            .connectionString(CONNECTION_STRING)
            // The client always uses https://localhost.
            .addPolicy((context, next) -> {
                var request = context.getHttpRequest();
                request.setUrl(UrlBuilder.parse(request.getUrl()).setScheme("http").setPort(5672).toString());
                return next.process();
            })
            .buildClient();

        var queue = administration.createQueue("orders");
        System.out.println("Created: " + queue.getName());
    }
}
