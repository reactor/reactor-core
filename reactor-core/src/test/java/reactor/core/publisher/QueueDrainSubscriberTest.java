/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.openjdk.jol.info.ClassLayout;

import static org.assertj.core.api.Assertions.assertThat;

public class QueueDrainSubscriberTest {

	@Test
	@Tag("slow")
	void objectPadding() {
		ClassLayout layout = ClassLayout.parseClass(QueueDrainSubscriber.class);

		AtomicLong currentPaddingSize = new AtomicLong();
		List<String> fields = new ArrayList<>();
		List<Long> paddingSizes = new ArrayList<>();

		layout.fields().forEach(f -> {
			if (f.name().startsWith("pad")) {
				currentPaddingSize.addAndGet(f.size());
			} else {
				if (currentPaddingSize.get() > 0) {
					fields.add("[padding]");
					paddingSizes.add(currentPaddingSize.getAndSet(0));
				}
				fields.add(f.name());
			}
		});
		if (currentPaddingSize.get() > 0) {
			fields.add("[padding]");
			paddingSizes.add(currentPaddingSize.getAndSet(0));
		}

		assertThat(fields).containsExactly(
				"[padding]",
				"wip",
				"[padding]",
				"requested",
				"[padding]",
				"cancelled",
				"done",
				"actual",
				"queue",
				"error"
		);

		assertThat(paddingSizes).containsExactly(128L, 128L, 128L);
	}
}
