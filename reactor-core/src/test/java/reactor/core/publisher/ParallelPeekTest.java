/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import org.junit.jupiter.api.Test;
import reactor.core.Scannable;
import reactor.test.StepVerifier;
import reactor.util.concurrent.Queues;

import static org.assertj.core.api.Assertions.assertThat;

public class ParallelPeekTest {

	@Test
	public void parallelism() {
		ParallelFlux<Integer> source = Flux.just(500, 300).parallel(10);
		ParallelPeek<Integer> test = new ParallelPeek<>(source, null, null, null, null, null, null, null, null);

		assertThat(test.parallelism())
				.isEqualTo(source.parallelism())
				.isEqualTo(10);
	}

	@Test
	public void scanOperator() {
		ParallelSource<Integer> source = new ParallelSource<>(Flux.just(500, 300), 10, 123, Queues.one());
		ParallelPeek<Integer> test = new ParallelPeek<>(source, null, null, null, null, null, null, null, null);

		assertThat(test.scan(Scannable.Attr.PARENT)).isSameAs(source);
		assertThat(test.scan(Scannable.Attr.PREFETCH))
				.isEqualTo(source.getPrefetch())
				.isEqualTo(test.getPrefetch())
				.isEqualTo(123);
		assertThat(test.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.SYNC);
	}

	@Test
	public void conditional() {
		Flux<Integer> source = Flux.range(1, 1_000);
		for (int i = 1; i < 33; i++) {
			Flux<Integer> result = ParallelFlux.from(source, i)
			                                   .doOnNext(d -> {})
			                                   .filter(t -> true)
			                                   .sequential();

			StepVerifier.create(result)
			            .expectNextCount(1_000)
			            .verifyComplete();
		}
	}
}
