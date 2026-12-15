/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;


import org.junit.jupiter.api.Test;
import reactor.core.Scannable;

import static org.assertj.core.api.Assertions.assertThat;

public class MonoContextWriteRestoringThreadLocalsTest {

    @Test
    public void scanOperator(){
        MonoContextWriteRestoringThreadLocals<Integer> test =
                new MonoContextWriteRestoringThreadLocals<>(Mono.just(1), c -> c);

        assertThat(test.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.SYNC);
    }
}