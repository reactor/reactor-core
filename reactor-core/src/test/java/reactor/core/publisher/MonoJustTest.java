/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.util.Optional;

import org.junit.jupiter.api.Test;
import reactor.core.Fuseable;
import reactor.core.Scannable;
import reactor.test.StepVerifier;
import reactor.test.subscriber.AssertSubscriber;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

public class MonoJustTest {

    @Test
    public void nullValue() {
		assertThatExceptionOfType(NullPointerException.class).isThrownBy(() -> {
			new MonoJust<Integer>(null);
		});
	}

    @Test
    public void valueSame() {
	    try {
		    assertThat(new MonoJust<>(1).call()).isEqualTo(1);
	    }
	    catch (Exception e) {
		    e.printStackTrace();
	    }
    }

    @Test
    public void normal() {
	    StepVerifier.create(Mono.just(1))
	                .expectNext(1)
	                .verifyComplete();
    }

    @Test
    public void normalOptional() {
	    StepVerifier.create(Mono.justOrEmpty(Optional.of(1)))
	                .expectNext(1)
	                .verifyComplete();
    }

	@Test
	public void normalOptionalOfNullable() {
		StepVerifier.create(Mono.justOrEmpty(Optional.ofNullable(null)))
				.verifyComplete();
	}

	@Test
	public void normalScalarOptionalEmpty() {
		StepVerifier.create(Mono.justOrEmpty(null))
		            .verifyComplete();
	}


	@Test
	public void normalScalarOptionalEmpty2() {
		StepVerifier.create(Mono.justOrEmpty((Object)null))
		            .verifyComplete();
	}

	@Test
	public void normalScalarOptional() {
		StepVerifier.create(Mono.justOrEmpty(1))
		            .expectNext(1)
		            .verifyComplete();
	}

    @Test
    public void normalOptionalEmpty() {
        StepVerifier.create(Mono.justOrEmpty(Optional.empty()))
                    .verifyComplete();
    }

    @Test
    public void normalBackpressured() {
        AssertSubscriber<Integer> ts = AssertSubscriber.create(0);

        Mono.just(1).subscribe(ts);

        ts.assertNoValues()
          .assertNotComplete()
          .assertNoError();

        ts.request(1);

        ts.assertValues(1)
          .assertComplete()
          .assertNoError();
    }

    @Test
    public void fused() {
        AssertSubscriber<Integer> ts = AssertSubscriber.create();
        ts.requestedFusionMode(Fuseable.ANY);
        
        Mono.just(1).subscribe(ts);
        
        ts.assertFuseableSource()
        .assertFusionMode(Fuseable.SYNC)
        .assertValues(1);
    }

	@Test
	public void onMonoSuccessReturnOnBlock() {
		assertThat(Mono.just("test")
		               .block()).isEqualToIgnoringCase("test");
	}

	@Test
	public void scanOperator() {
    	MonoJust s = new MonoJust<>("foo");

    	assertThat(s.scan(Scannable.Attr.BUFFERED)).isEqualTo(1);
    	assertThat(s.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.SYNC);
	}

}
