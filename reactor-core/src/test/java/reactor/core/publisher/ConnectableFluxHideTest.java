/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;


import org.junit.jupiter.api.Test;
import reactor.core.Fuseable;
import reactor.core.Scannable;

import static org.assertj.core.api.Assertions.assertThat;

public class ConnectableFluxHideTest {

	@Test
	public void hideApiPreservesConnectableFlux() {
		ConnectableFlux<Integer> connectableFlux = Flux.range(1, 4).replay();

		assertThat(connectableFlux).as("original is Fuseable").isInstanceOf(Fuseable.class);

		//this validates the hide() maintains the API
		connectableFlux = connectableFlux.hide();
		connectableFlux.connect();

		assertThat(connectableFlux).as("hidden is not fuseable").isNotInstanceOf(Fuseable.class);
	}

	@Test
	public void scanOperator() throws Exception {
		ConnectableFlux<Integer> source = Flux.range(1, 4).publish();
		ConnectableFluxHide<Integer> test = new ConnectableFluxHide<>(source);

		assertThat(test.scan(Scannable.Attr.PARENT)).isSameAs(source);
		assertThat(test.scan(Scannable.Attr.PREFETCH))
				.isEqualTo(256)
				.isEqualTo(source.getPrefetch());
		assertThat(test.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.SYNC);
	}
}
