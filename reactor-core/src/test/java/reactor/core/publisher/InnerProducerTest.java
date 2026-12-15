/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import org.junit.jupiter.api.Test;
import reactor.core.CoreSubscriber;
import reactor.core.Scannable;

import static org.assertj.core.api.Assertions.assertThat;

public class InnerProducerTest {

	@Test
	public void scanDefaultMethod() {
		CoreSubscriber<String> actual = new LambdaSubscriber<>(null, null, null, null);
		InnerProducer<String> test = new InnerProducer<String>() {
			@Override
			public CoreSubscriber<? super String> actual() {
				return actual;
			}

			@Override
			public void request(long n) { }

			@Override
			public void cancel() { }
		};

		assertThat(test.scan(Scannable.Attr.ACTUAL)).isSameAs(actual);
	}
}
