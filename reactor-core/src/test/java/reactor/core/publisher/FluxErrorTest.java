/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import reactor.core.CoreSubscriber;
import reactor.core.Scannable;
import reactor.test.StepVerifier;

import static org.assertj.core.api.Assertions.assertThat;

public class FluxErrorTest {

	@Test
	public void normal() {
		StepVerifier.create(Flux.error(new Exception("test")))
		            .verifyErrorMessage("test");
	}

	@Test
	public void normalOnRequest() {
		StepVerifier.create(Flux.error(new Exception("test"), true))
		            .verifyErrorMessage("test");
	}

	@Test
	public void scanOperator(){
		FluxError test = new FluxError<>(new IllegalStateException("boom"));

		assertThat(test.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.SYNC);
	}

    @Test
    public void scanSubscription() {
	    @SuppressWarnings("unchecked") CoreSubscriber<String> subscriber = Mockito.mock(InnerOperator.class);
        FluxErrorOnRequest.ErrorSubscription test =
                new FluxErrorOnRequest.ErrorSubscription(subscriber, new IllegalStateException("boom"));

        assertThat(test.scan(Scannable.Attr.TERMINATED)).isFalse();
        assertThat(test.scan(Scannable.Attr.CANCELLED)).isFalse();
        assertThat(test.scan(Scannable.Attr.ACTUAL)).isSameAs(subscriber);
        assertThat(test.scan(Scannable.Attr.ERROR)).hasMessage("boom");
        test.request(1);
        assertThat(test.scan(Scannable.Attr.TERMINATED)).isTrue();
    }

    @Test
    public void scanSubscriptionCancelled() {
	    @SuppressWarnings("unchecked")
	    CoreSubscriber<String> subscriber = Mockito.mock(CoreSubscriber.class);
	    FluxErrorOnRequest.ErrorSubscription test =
                new FluxErrorOnRequest.ErrorSubscription(subscriber, new IllegalStateException("boom"));

        assertThat(test.scan(Scannable.Attr.CANCELLED)).isFalse();
        test.cancel();
        assertThat(test.scan(Scannable.Attr.CANCELLED)).isTrue();
    }
}
