/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import org.junit.jupiter.api.Test;
import reactor.core.Scannable;
import reactor.test.subscriber.AssertSubscriber;

import static org.assertj.core.api.Assertions.assertThat;

public class MonoNeverTest {

	@Test
	public void normal() {
		Mono.never()
		    .subscribeWith(AssertSubscriber.create())
		    .assertSubscribed()
		    .assertNoError()
		    .assertNotComplete();
	}

	@Test
	public void scanOperator() {
		MonoNever test = new MonoNever();

		assertThat(test.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.SYNC);
	}
}
