/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import org.junit.jupiter.api.Test;
import reactor.core.Scannable;
import reactor.test.subscriber.AssertSubscriber;

import static java.util.Collections.singleton;
import static org.assertj.core.api.Assertions.assertThat;

public class MonoHandleTest {

	@Test
	public void normal() {
		Mono.just(1)
		    .handle((v, s) -> s.next(v * 2))
		    .subscribeWith(AssertSubscriber.create())
		    .assertContainValues(singleton(2))
		    .assertNoError()
		    .assertComplete();
	}
	@Test
	public void normalHide() {
		Mono.just(1)
		    .hide()
		    .handle((v, s) -> s.next(v * 2))
		    .subscribeWith(AssertSubscriber.create())
		    .assertContainValues(singleton(2))
		    .assertNoError()
		    .assertComplete();
	}

	@Test
	public void filterNullMapResult() {
		Mono.just(1)
		    .handle((v, s) -> { /*ignore*/ })
		    .subscribeWith(AssertSubscriber.create())
		    .assertValueCount(0)
		    .assertNoError()
		    .assertComplete();
	}

	@Test
	public void scanOperator(){
	    MonoHandle<Integer, Integer> test = new MonoHandle<>(Mono.just(1), (v, s) -> {});

	    assertThat(test.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.SYNC);
	}

	@Test
	public void scanFuseableOperator(){
		MonoHandleFuseable<Integer, Integer> test = new MonoHandleFuseable<>(Mono.just(1), (v, s) -> {});

		assertThat(test.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.SYNC);
	}
}
