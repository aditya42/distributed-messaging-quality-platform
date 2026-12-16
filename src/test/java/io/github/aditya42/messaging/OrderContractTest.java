package io.github.aditya42.messaging;

import static org.assertj.core.api.Assertions.assertThat;

import au.com.dius.pact.consumer.MessagePactBuilder;
import au.com.dius.pact.consumer.dsl.PactDslJsonBody;
import au.com.dius.pact.consumer.junit5.*;
import au.com.dius.pact.core.model.PactSpecVersion;
import au.com.dius.pact.core.model.annotations.Pact;
import au.com.dius.pact.core.model.messaging.Message;
import au.com.dius.pact.core.model.messaging.MessagePact;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(PactConsumerTestExt.class)
@PactTestFor(providerName = "OrderService", providerType = ProviderType.ASYNCH, pactVersion = PactSpecVersion.V3)
class OrderContractTest {
    static final String ID = "90d12595-c01e-45e7-8bde-abc623ad8ca0";
    static final String EVENT = "aaac2662-d713-4378-8023-02091b765c5e";

    @Pact(consumer = "OrderProjections", provider = "OrderService")
    public MessagePact orderCreated(MessagePactBuilder builder) {
        return builder.expectsToReceive("a v1 order for two books")
                .withContent(new PactDslJsonBody()
                        .numberValue("schemaVersion", 1).stringValue("type", "ORDER_CREATED")
                        .stringValue("eventId", EVENT).stringValue("orderId", ID)
                        .integerType("createdAtMs", 1785000000000L).stringValue("correlationId", "trace-7")
                        .stringValue("sku", "BOOK").numberValue("quantity", 2)
                        .numberValue("unitPriceCents", 500).numberValue("totalCents", 1000))
                .toPact(MessagePact.class);
    }

    @Test
    @PactTestFor(pactMethod = "orderCreated")
    void sharedConsumerAcceptsContract(List<Message> messages) {
        var event = new EventCodec().decode(messages.getFirst().contentsAsString(), ID, "trace-7");
        assertThat(event.totalCents()).isEqualTo(1000);
        assertThat(event.quantity()).isEqualTo(2);
        assertThat(event.sku()).isEqualTo("BOOK");
    }
}
