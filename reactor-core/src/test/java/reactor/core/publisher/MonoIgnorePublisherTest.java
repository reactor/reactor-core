/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import org.junit.jupiter.api.Test;
import reactor.core.Scannable;
import reactor.test.StepVerifier;

import static org.assertj.core.api.Assertions.assertThat;

public class MonoIgnorePublisherTest {

    @Test
    public void normal() {
        StepVerifier.create(Mono.ignoreElements(Mono.just("foo")))
                .expectSubscription()
                .verifyComplete();
    }

    @Test
    public void scanOperator(){
        MonoIgnoreElement<String> test = new MonoIgnoreElement<>(Mono.just("foo"));

        assertThat(test.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.SYNC);
    }
}