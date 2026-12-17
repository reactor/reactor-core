/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import reactor.core.Scannable;
import reactor.test.MockUtils;

import static org.assertj.core.api.Assertions.assertThat;

public class FluxAutoConnectFuseableTest {

	@Test
	public void scanMain() {
		@SuppressWarnings("unchecked")
		ConnectableFlux<String> source = Mockito.mock(MockUtils.TestScannableConnectableFlux.class);
		Mockito.when(source.getPrefetch()).thenReturn(888);
		FluxAutoConnectFuseable<String> test = new FluxAutoConnectFuseable<>(source, 123, d -> { });

		assertThat(test.scan(Scannable.Attr.PARENT)).isSameAs(source);
		assertThat(test.scan(Scannable.Attr.PREFETCH)).isEqualTo(888);
		assertThat(test.scan(Scannable.Attr.CAPACITY)).isEqualTo(123);
		assertThat(test.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.SYNC);
	}

}
