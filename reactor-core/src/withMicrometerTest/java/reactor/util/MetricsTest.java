/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.util;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * @author Simon Baslé
 */
@SuppressWarnings("deprecation")
public class MetricsTest {

	@Test
	public void smokeTestMicrometerActiveInTests() {
		assertThat(Metrics.isInstrumentationAvailable()).isTrue();
		Metrics.MicrometerConfiguration.getRegistry();
	}

}
