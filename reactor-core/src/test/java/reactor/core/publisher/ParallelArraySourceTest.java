/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import org.junit.jupiter.api.Test;
import org.reactivestreams.Publisher;
import reactor.core.Scannable;

import static org.assertj.core.api.Assertions.assertThat;
import static reactor.core.publisher.Flux.just;

public class ParallelArraySourceTest {

	@Test
	public void parallelism() {
		@SuppressWarnings("unchecked")
		Publisher<Integer>[] sources = new Publisher[2];
		sources[0] = Flux.range(1, 4);
		sources[1] = just(10);
		ParallelArraySource<Integer> test = new ParallelArraySource<>(sources);

		assertThat(test.parallelism()).isEqualTo(2);
	}

	@Test
	public void scanOperator(){
		@SuppressWarnings("unchecked")
		Publisher<Integer>[] sources = new Publisher[2];
		sources[0] = Flux.range(1, 4);
		sources[1] = just(10);
		ParallelArraySource<Integer> test = new ParallelArraySource<>(sources);

		assertThat(test.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.SYNC);
	}

}
