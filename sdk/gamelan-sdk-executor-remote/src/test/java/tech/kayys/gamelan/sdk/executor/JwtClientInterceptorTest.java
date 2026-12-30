package tech.kayys.gamelan.sdk.executor;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;

class JwtClientInterceptorTest {

    @Test
    void addsBearerAuthorizationMetadataToEveryCall() {
        AtomicReference<Metadata> capturedHeaders = new AtomicReference<>();
        Channel channel = new Channel() {
            @Override
            public <ReqT, RespT> ClientCall<ReqT, RespT> newCall(
                    MethodDescriptor<ReqT, RespT> method, CallOptions callOptions) {
                return new ClientCall<>() {
                    @Override
                    public void start(Listener<RespT> responseListener, Metadata headers) {
                        capturedHeaders.set(headers);
                    }

                    @Override
                    public void request(int numMessages) {
                    }

                    @Override
                    public void cancel(String message, Throwable cause) {
                    }

                    @Override
                    public void halfClose() {
                    }

                    @Override
                    public void sendMessage(ReqT message) {
                    }
                };
            }

            @Override
            public String authority() {
                return "test";
            }
        };

        ClientCall<String, String> call = new JwtClientInterceptor("test.jwt.token")
                .interceptCall(null, CallOptions.DEFAULT, channel);
        call.start(new ClientCall.Listener<>() {
        }, new Metadata());

        Metadata.Key<String> authorization = Metadata.Key.of(
                "authorization", Metadata.ASCII_STRING_MARSHALLER);
        assertEquals("Bearer test.jwt.token", capturedHeaders.get().get(authorization));
    }
}
