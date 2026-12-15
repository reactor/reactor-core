/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import org.junit.jupiter.api.Test;
import reactor.core.Fuseable;
import reactor.core.Scannable;

import static org.assertj.core.api.Assertions.assertThat;

public class MonoHideTest {

	@Test
	public void normal() {
		Mono<Integer> f = Mono.just(1);
		assertThat(f).isInstanceOf(Fuseable.ScalarCallable.class);
		f = f.hide();
		assertThat(f).isNotInstanceOf(Fuseable.ScalarCallable.class);
		assertThat(f).isInstanceOf(MonoHide.class);
	}

	@Test
	public void scanOperator(){
		Mono<Integer> parent = Mono.just(1);
		MonoHide<Integer> test = new MonoHide<>(parent);

	    assertThat(test.scan(Scannable.Attr.PARENT)).isSameAs(parent);
	    assertThat(test.scan(Scannable.Attr.PREFETCH)).isEqualTo(Integer.MAX_VALUE);
	    assertThat(test.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.SYNC);
	}
}
