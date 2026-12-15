/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher.loop;

import org.junit.jupiter.api.Test;
import reactor.core.publisher.FluxGroupByTest;

/**
 * @author Stephane Maldini
 */
public class FluxGroupByLoop {

	final FluxGroupByTest groupByTest = new FluxGroupByTest();

	@Test
	public void twoGroupsLongAsyncMergeHiddenLoop() {
		for (int i = 0; i < 100; i++) {
			groupByTest.twoGroupsLongAsyncMergeHidden();
		}
	}

	@Test
	public void twoGroupsLongAsyncMergeLoop() {
		for (int i = 0; i < 100; i++) {
			groupByTest.twoGroupsLongAsyncMerge();
		}
	}

}
