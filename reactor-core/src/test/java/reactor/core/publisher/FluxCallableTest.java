/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.io.IOException;

import org.junit.jupiter.api.Test;
import reactor.core.Scannable;
import reactor.test.subscriber.AssertSubscriber;

import static org.assertj.core.api.Assertions.assertThat;

public class FluxCallableTest {

	@Test
	public void callableReturnsNull() {
		AssertSubscriber<Integer> ts = AssertSubscriber.create();

		Mono.<Integer>fromCallable(() -> null).log().flux()
		                                      .subscribe(ts);

		ts.assertNoValues()
		  .assertNoError()
		  .assertComplete();
	}

	@Test
	public void normal() {
		AssertSubscriber<Integer> ts = AssertSubscriber.create();

		Mono.fromCallable(() -> 1)
		    .flux()
		    .subscribe(ts);

		ts.assertValues(1)
		  .assertComplete()
		  .assertNoError();
	}

	@Test
	public void normalBackpressured() {
		AssertSubscriber<Integer> ts = AssertSubscriber.create(0);

		Mono.fromCallable(() -> 1)
		    .flux()
		    .subscribe(ts);

		ts.assertNoValues()
		  .assertNotComplete()
		  .assertNoError();

		ts.request(1);

		ts.assertValues(1)
		  .assertComplete()
		  .assertNoError();
	}

	@Test
	public void callableThrows() {
		AssertSubscriber<Object> ts = AssertSubscriber.create();

		Mono.fromCallable(() -> {
			throw new IOException("forced failure");
		})
		    .flux()
		    .subscribe(ts);

		ts.assertNoValues()
		  .assertNotComplete()
		  .assertError(IOException.class)
		  .assertErrorMessage("forced failure");
	}

	@Test
	public void scanOperator(){
	    FluxCallable<Integer> test = new FluxCallable<>(() -> 1	);

	    assertThat(test.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.SYNC);
	}
}
