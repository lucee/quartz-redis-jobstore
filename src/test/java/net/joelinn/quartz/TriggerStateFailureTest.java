package net.joelinn.quartz;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.ObjectMapper;
import net.joelinn.quartz.jobstore.RedisClusterStorage;
import net.joelinn.quartz.jobstore.RedisStorage;
import net.joelinn.quartz.jobstore.RedisTriggerState;
import net.joelinn.quartz.jobstore.jedis.JedisClusterCommandsWrapper;
import net.joelinn.quartz.jobstore.mixin.CronTriggerMixin;
import net.joelinn.quartz.jobstore.mixin.JobDetailMixin;
import net.joelinn.quartz.jobstore.mixin.TriggerMixin;
import org.junit.Test;
import org.mockito.invocation.InvocationOnMock;
import org.quartz.*;
import org.quartz.impl.triggers.CronTriggerImpl;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.commands.JedisCommands;
import redis.clients.jedis.exceptions.JedisDataException;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;

import static org.junit.Assert.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/**
 * LDEV-7233: a rejected state change must not leave a trigger without a state, and errors which cannot be thrown
 * must reach the scheduler listeners.
 */
public class TriggerStateFailureTest extends BaseTest {

    private boolean rejectZadd;

    private ObjectMapper mapper() {
        return new ObjectMapper()
                .addMixIn(CronTrigger.class, CronTriggerMixin.class)
                .addMixIn(SimpleTrigger.class, TriggerMixin.class)
                .addMixIn(JobDetail.class, JobDetailMixin.class)
                .setSerializationInclusion(JsonInclude.Include.NON_NULL);
    }

    /** The commands of the cluster storage, executed on the single test server, with ZADD optionally rejected. */
    private JedisClusterCommandsWrapper clusterCommands() {
        return mock(JedisClusterCommandsWrapper.class, (InvocationOnMock call) -> {
            Method method = call.getMethod();
            if (rejectZadd && "zadd".equals(method.getName())) {
                throw new JedisDataException("OOM command not allowed when used memory > 'maxmemory'.");
            }
            try {
                return JedisCommands.class.getMethod(method.getName(), method.getParameterTypes())
                        .invoke(jedis, call.getRawArguments());
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        });
    }

    private CronTriggerImpl trigger() {
        CronTriggerImpl trigger = getCronTrigger("t1", "g1", getJobDetail().getKey());
        trigger.setCalendarName(null);
        return trigger;
    }

    private void assertOnlyIn(RedisTriggerState expected, String key) {
        for (RedisTriggerState state : RedisTriggerState.values()) {
            assertEquals(state.name(), state == expected, jedis.zscore(schema.triggerStateKey(state), key) != null);
        }
    }

    @Test
    public void clusterKeepsOldStateWhenNewStateIsRejected() throws Exception {
        RedisClusterStorage storage = new RedisClusterStorage(schema, mapper(), mockScheduleSignaler, "s1", 2000);
        JedisClusterCommandsWrapper commands = clusterCommands();
        CronTriggerImpl trigger = trigger();
        String key = schema.triggerHashKey(trigger.getKey());
        storage.storeTrigger(trigger, false, commands);
        assertOnlyIn(RedisTriggerState.WAITING, key);

        rejectZadd = true;
        assertThrows(JedisDataException.class, () -> storage.setTriggerState(RedisTriggerState.ACQUIRED, 1, key, true, commands));
        assertOnlyIn(RedisTriggerState.WAITING, key);
        // storing the trigger again, as misfire handling does
        assertThrows(JedisDataException.class, () -> storage.storeTrigger(trigger, true, commands));
        assertOnlyIn(RedisTriggerState.WAITING, key);

        rejectZadd = false;
        assertTrue(storage.setTriggerState(RedisTriggerState.ACQUIRED, 1, key, true, commands));
        assertOnlyIn(RedisTriggerState.ACQUIRED, key);
        assertEquals("s1", jedis.get(schema.triggerLockKey(trigger.getKey())));
        // same state again, as when a misfired trigger is stored again
        assertTrue(storage.setTriggerState(RedisTriggerState.ACQUIRED, 2, key, true, commands));
        assertEquals("s1", jedis.get(schema.triggerLockKey(trigger.getKey())));

        storage.storeTrigger(trigger, true, commands);
        assertOnlyIn(RedisTriggerState.WAITING, key);
        assertNull(jedis.get(schema.triggerLockKey(trigger.getKey())));

        trigger.setNextFireTime(null);
        storage.storeTrigger(trigger, true, commands);
        assertOnlyIn(null, key);
    }

    @Test
    public void restoreKeepsOldStateWhenNewStateIsRejected() throws Exception {
        final boolean[] reject = { false };
        RedisStorage storage = new RedisStorage(schema, mapper(), mockScheduleSignaler, "s1", 2000) {
            @Override
            public boolean setTriggerState(RedisTriggerState state, double score, String triggerHashKey, Jedis jedis) throws JobPersistenceException {
                if (reject[0]) {
                    throw new JobPersistenceException("OOM command not allowed when used memory > 'maxmemory'.");
                }
                return super.setTriggerState(state, score, triggerHashKey, jedis);
            }
        };
        CronTriggerImpl trigger = trigger();
        String key = schema.triggerHashKey(trigger.getKey());
        storage.storeTrigger(trigger, false, jedis);
        storage.setTriggerState(RedisTriggerState.ACQUIRED, 1, key, true, jedis);

        reject[0] = true;
        assertThrows(JobPersistenceException.class, () -> storage.storeTrigger(trigger, true, jedis));
        assertOnlyIn(RedisTriggerState.ACQUIRED, key);

        reject[0] = false;
        storage.storeTrigger(trigger, true, jedis);
        assertOnlyIn(RedisTriggerState.WAITING, key);
        assertNull(jedis.get(schema.triggerLockKey(trigger.getKey())));

        trigger.setNextFireTime(null);
        storage.storeTrigger(trigger, true, jedis);
        assertOnlyIn(null, key);
    }

    @Test
    public void swallowedErrorsReachTheListeners() throws Exception {
        JobDetail job = JobBuilder.newJob(TestJobNonConcurrent.class).withIdentity("testJob", "testGroup").build();
        CronTriggerImpl trigger = trigger();
        jobStore.storeJobAndTrigger(job, trigger);
        jobStore.setHeartbeatInterval(100);
        jobStore.schedulerStarted();
        try {
            // every command on these keys now fails with WRONGTYPE
            jedis.del(schema.triggerStateKey(RedisTriggerState.ACQUIRED));
            jedis.set(schema.triggerStateKey(RedisTriggerState.ACQUIRED), "broken");
            jedis.set(schema.blockedJobsSet(), "broken");
            jedis.del(schema.jobTriggersSetKey(job.getKey()));
            jedis.set(schema.jobTriggersSetKey(job.getKey()), "broken");
            jedis.del(schema.lastInstanceActiveTime());
            jedis.set(schema.lastInstanceActiveTime(), "broken");

            jobStore.releaseAcquiredTrigger(trigger);
            jobStore.triggeredJobComplete(trigger, job, Trigger.CompletedExecutionInstruction.NOOP);

            verify(mockScheduleSignaler).notifySchedulerListenersError(eq("Could not release acquired trigger."), any(SchedulerException.class));
            verify(mockScheduleSignaler).notifySchedulerListenersError(eq("Could not handle job completion."), any(SchedulerException.class));
            verify(mockScheduleSignaler, timeout(5000).atLeastOnce()).notifySchedulerListenersError(startsWith("Could not register the scheduler as alive"), any(SchedulerException.class));
        } finally {
            jedis.flushDB();
            jobStore.shutdown();
        }
    }
}
