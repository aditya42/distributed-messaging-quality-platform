package io.github.aditya42.messaging;

import au.com.dius.pact.provider.PactVerifyProvider;
import au.com.dius.pact.provider.junit5.*;
import au.com.dius.pact.provider.junitsupport.Provider;
import au.com.dius.pact.provider.junitsupport.loader.PactFolder;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.extension.ExtendWith;

@Provider("OrderService")
@PactFolder("target/pacts")
public class OrderProviderIT {
    @BeforeEach
    void configure(PactVerificationContext context) {
        context.setTarget(new MessageTestTarget(List.of(getClass().getPackageName())));
    }

    @TestTemplate
    @ExtendWith(PactVerificationInvocationContextProvider.class)
    void verifyGeneratedContract(PactVerificationContext context) {
        context.verifyInteraction();
    }

    @PactVerifyProvider("a v1 order for two books")
    public String makeMessage() {
        var request = new PlaceOrder(UUID.fromString(OrderContractTest.ID), "BOOK", 2, 500);
        return new EventCodec().encode(OrderEvent.create(request, "trace-7",
                UUID.fromString(OrderContractTest.EVENT), System.currentTimeMillis()));
    }
}
