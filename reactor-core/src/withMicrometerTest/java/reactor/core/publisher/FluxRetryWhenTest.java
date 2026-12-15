/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.time.Duration;

import io.micrometer.context.ContextRegistry;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import reactor.test.StepVerifier;
import reactor.util.retry.Retry;

public class FluxRetryWhenTest {

	//https://github.com/reactor/reactor-core/issues/3361
	@Test
	void ensuresContextPropagationIsAvailableWithinRetry() {
		ContextRegistry globalRegistry = ContextRegistry.getInstance();

		globalRegistry.registerThreadLocalAccessor("MDC",
				MDC::getCopyOfContextMap,
				MDC::setContextMap,
				MDC::clear);
		Hooks.enableAutomaticContextPropagation();

		String givenContextKey = "contextKey";
		String givenContextValue = "contextValue";

		MDC.put(givenContextKey, givenContextValue);

		Exception expectedException = new Exception("expectedException");
		Exception tooManyRetriesException = new Exception("tooManyRetriesException");
		Mono.error(expectedException)
		    .retryWhen(Retry.backoff(2, Duration.ofMillis(1))
		                    .filter(t -> {
			                    Assertions.assertThat(MDC.get(givenContextKey))
			                              .isEqualTo(givenContextValue);
			                    return false;
		                    })
		                    .doBeforeRetry(signal -> Assertions.assertThat(MDC.get(
				                                                       givenContextKey))
		                                                       .isEqualTo(
				                                                       givenContextValue))
		                    .onRetryExhaustedThrow((retryBackoffSpec, retrySignal) -> tooManyRetriesException))
		    .onErrorComplete(expectedException::equals)
		    .contextCapture()
		    .as(StepVerifier::create)
		    .verifyComplete();
	}
}
