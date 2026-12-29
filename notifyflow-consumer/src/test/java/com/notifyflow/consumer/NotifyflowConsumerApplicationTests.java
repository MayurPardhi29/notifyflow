
package com.notifyflow.consumer;

import com.notifyflow.consumer.config.IntegrationTestContainers;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest
class NotifyflowConsumerApplicationTests
		extends IntegrationTestContainers {

	@Autowired
	private JdbcTemplate jdbcTemplate;

	@Autowired
	private RabbitTemplate rabbitTemplate;

	@Test
	void postgresContainerShouldBeReachable() {
		assertEquals(
				1,
				jdbcTemplate.queryForObject("SELECT 1", Integer.class)
		);
	}

	@Test
	void rabbitMqContainerShouldBeReachable() {
		Boolean open = rabbitTemplate.execute(
				channel -> channel.isOpen()
		);

		assertTrue(Boolean.TRUE.equals(open));
	}
}
