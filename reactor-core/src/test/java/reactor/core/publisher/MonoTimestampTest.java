/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.time.Duration;

import org.junit.jupiter.api.Test;
import reactor.test.StepVerifier;
import reactor.util.function.Tuple2;

public class MonoTimestampTest {

	Mono<Tuple2<Long, String>> scenario_aMonoCanBeTimestamped(){
		return Mono.just("test")
		           .timestamp();
	}

	@Test
	public void aMonoCanBeTimestamped(){
		StepVerifier.withVirtualTime(this::scenario_aMonoCanBeTimestamped, 0)
		            .thenAwait(Duration.ofSeconds(2))
		            .thenRequest(1)
		            .expectNextMatches(t -> t.getT1() == 2000 && t.getT2().equals("test"))
		            .verifyComplete();
	}
}
