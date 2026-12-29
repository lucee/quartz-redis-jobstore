package net.joelinn.quartz;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.ObjectMapper;
import net.joelinn.quartz.jobstore.RedisClusterStorage;
import net.joelinn.quartz.jobstore.RedisJobStore;
import net.joelinn.quartz.jobstore.RedisStorage;
import net.joelinn.quartz.jobstore.RedisTriggerState;
import net.joelinn.quartz.jobstore.jedis.JedisClusterCommandsWrapper;
import net.joelinn.quartz.jobstore.mixin.CronTriggerMixin;
import net.joelinn.quartz.jobstore.mixin.JobDetailMixin;
import net.joelinn.quartz.jobstore.mixin.TriggerMixin;
import org.junit.Test;
import org.junit.function.ThrowingRunnable;
import org.mockito.invocation.InvocationOnMock;
import org.quartz.*;
import org.quartz.impl.triggers.CronTriggerImpl;
import org.quartz.spi.ClassLoadHelper;
import org.quartz.spi.OperableTrigger;
import org.quartz.spi.SchedulerSignaler;
import org.quartz.spi.TriggerFiredBundle;
import org.quartz.spi.TriggerFiredResult;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.commands.JedisCommands;
import redis.clients.jedis.exceptions.JedisDataException;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;

import static org.junit.Assert.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/**
 * LDEV-7233: a rejected state change must not leave a trigger without a state, and errors which cannot be thrown
 * must reach the scheduler listeners.
 */
public class TriggerStateFailureTest extends BaseTest {

    private boolean rejectZadd;
    private boolean fillAfterLock;
    private boolean fillAfterFirst;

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

    private void setMaxMemory(String value) {
        jedis.configSet("maxmemory", value);
    }

    /** Runs the call while Redis is over maxmemory and expects the OOM rejection to be thrown. */
    private void assertRejectedWhenFull(ThrowingRunnable call) {
        setMaxMemory("1");
        try {
            Throwable e = assertThrows(Exception.class, call);
            while (e.getCause() != null) e = e.getCause();
            assertTrue(e.toString(), String.valueOf(e.getMessage()).contains("OOM"));
        } finally {
            setMaxMemory("0");
        }
    }

    private List<OperableTrigger> acquire(RedisStorage storage) throws Exception {
        List<OperableTrigger> acquired = storage.acquireNextTriggers(System.currentTimeMillis() + 120_000, 10, 0, jedis);
        assertEquals(1, acquired.size());
        return acquired;
    }

    @Test
    public void writesRejectedAtMaxMemoryAreThrown() throws Exception {
        RedisStorage storage = new RedisStorage(schema, mapper(), mockScheduleSignaler, "s1", 2000);
        JobDetail job = JobBuilder.newJob(TestJobNonConcurrent.class).withIdentity("testJob", "testGroup").build();
        CronTriggerImpl trigger = trigger();
        String key = schema.triggerHashKey(trigger.getKey());

        assertRejectedWhenFull(() -> storage.storeJob(job, false, jedis));
        assertFalse(jedis.exists(schema.jobHashKey(job.getKey())));
        storage.storeJob(job, false, jedis);
        assertRejectedWhenFull(() -> storage.storeTrigger(trigger, false, jedis));
        storage.storeTrigger(trigger, false, jedis);
        assertRejectedWhenFull(() -> storage.storeCalendar("cal", getCalendar(), false, false, jedis));

        // storing the trigger again keeps its state
        assertRejectedWhenFull(() -> storage.storeTrigger(trigger, true, jedis));
        assertOnlyIn(RedisTriggerState.WAITING, key);
        assertRejectedWhenFull(() -> storage.setTriggerState(RedisTriggerState.ACQUIRED, 1, key, true, jedis));
        assertOnlyIn(RedisTriggerState.WAITING, key);

        List<OperableTrigger> acquired = acquire(storage);
        assertRejectedWhenFull(() -> {
            throw storage.triggersFired(acquired, jedis).get(0).getException();
        });
        assertOnlyIn(RedisTriggerState.ACQUIRED, key);
        storage.triggersFired(acquired, jedis);
        assertOnlyIn(RedisTriggerState.BLOCKED, key);

        assertRejectedWhenFull(() -> storage.triggeredJobComplete(acquired.get(0), job, Trigger.CompletedExecutionInstruction.NOOP, jedis));
        assertOnlyIn(RedisTriggerState.BLOCKED, key);
        storage.triggeredJobComplete(acquired.get(0), job, Trigger.CompletedExecutionInstruction.NOOP, jedis);
        assertOnlyIn(RedisTriggerState.WAITING, key);
    }

    @Test
    public void fireRejectedAtMaxMemoryIsReturnedForConcurrentJob() throws Exception {
        RedisStorage storage = new RedisStorage(schema, mapper(), mockScheduleSignaler, "s1", 2000);
        storage.storeJob(getJobDetail(), false, jedis);
        storage.storeTrigger(trigger(), false, jedis);
        List<OperableTrigger> acquired = acquire(storage);
        assertRejectedWhenFull(() -> {
            throw storage.triggersFired(acquired, jedis).get(0).getException();
        });
        assertOnlyIn(RedisTriggerState.ACQUIRED, schema.triggerHashKey(acquired.get(0).getKey()));
    }

    @Test
    public void errorInsideTransactionIsReturned() throws Exception {
        RedisStorage storage = new RedisStorage(schema, mapper(), mockScheduleSignaler, "s1", 2000);
        storage.storeTrigger(trigger(), false, jedis);
        List<OperableTrigger> acquired = acquire(storage);
        // no job: the fire is a single transaction, and the ZADD inside it fails with WRONGTYPE
        jedis.set(schema.triggerStateKey(RedisTriggerState.WAITING), "broken");
        Exception e = storage.triggersFired(acquired, jedis).get(0).getException();
        assertTrue(String.valueOf(e), e instanceof JedisDataException);
        assertTrue(e.getMessage(), e.getMessage().contains("WRONGTYPE"));
    }

    /** A job store whose Redis fills up after the global lock was taken. */
    private RedisJobStore storeFillingAfterLock() throws Exception {
        RedisJobStore store = new RedisJobStore() {
            @Override
            public void initialize(ClassLoadHelper helper, SchedulerSignaler signaler) throws SchedulerConfigException {
                super.initialize(helper, signaler);
                storage = new RedisStorage(schema, mapper(), signaler, "s1", 2000) {
                    @Override
                    public void waitForLock(Jedis connection) {
                        super.waitForLock(connection);
                        if (fillAfterLock) setMaxMemory("1");
                    }

                    @Override
                    protected TriggerFiredBundle fireTrigger(OperableTrigger trigger, Jedis connection) throws JobPersistenceException, ClassNotFoundException {
                        TriggerFiredBundle bundle = super.fireTrigger(trigger, connection);
                        if (fillAfterFirst && bundle != null) setMaxMemory("1");
                        return bundle;
                    }

                    @Override
                    public boolean setTriggerState(RedisTriggerState state, double score, String key, boolean lock, Jedis connection) throws JobPersistenceException {
                        boolean added = super.setTriggerState(state, score, key, lock, connection);
                        if (fillAfterFirst && state == RedisTriggerState.ACQUIRED) setMaxMemory("1");
                        return added;
                    }
                };
            }
        };
        store.setHost(host);
        store.setPort(port);
        store.setDatabase((short) 1);
        store.setInstanceId("s1");
        store.initialize(null, mockScheduleSignaler);
        return store;
    }

    private void storeTwoStatefulJobs(RedisJobStore store) throws Exception {
        for (String name : new String[] { "a", "b" }) {
            JobDetail job = JobBuilder.newJob(TestJobNonConcurrent.class).withIdentity(name, "testGroup").build();
            CronTriggerImpl trigger = getCronTrigger(name, "g1", job.getKey());
            trigger.setCalendarName(null);
            store.storeJobAndTrigger(job, trigger);
        }
    }

    private List<OperableTrigger> acquireAll(RedisJobStore store) throws Exception {
        return store.acquireNextTriggers(System.currentTimeMillis() + 120_000, 10, 0);
    }

    @Test
    public void fireRejectedInsideBatchKeepsTheEarlierTrigger() throws Exception {
        RedisJobStore store = storeFillingAfterLock();
        try {
            storeTwoStatefulJobs(store);
            List<OperableTrigger> batch = new ArrayList<>(acquireAll(store));
            assertEquals(2, batch.size());
            // a trigger which is skipped must not shift the results: Quartz matches them by index
            batch.add(0, trigger());

            fillAfterFirst = true;
            List<TriggerFiredResult> results = store.triggersFired(batch);
            fillAfterFirst = false;
            setMaxMemory("0");

            assertEquals(3, results.size());
            assertNull(results.get(0).getTriggerFiredBundle());
            assertNull(results.get(0).getException());

            TriggerFiredBundle fired = results.get(1).getTriggerFiredBundle();
            assertNull(results.get(1).getException());
            assertNotNull(fired);
            assertEquals(batch.get(1).getKey(), fired.getTrigger().getKey());
            String first = schema.triggerHashKey(batch.get(1).getKey());
            String second = schema.triggerHashKey(batch.get(2).getKey());
            assertOnlyIn(RedisTriggerState.BLOCKED, first);

            Exception e = results.get(2).getException();
            assertTrue(String.valueOf(e), e instanceof RuntimeException && e.getMessage().contains("OOM"));
            assertNull(results.get(2).getTriggerFiredBundle());
            assertOnlyIn(RedisTriggerState.ACQUIRED, second);
            verify(mockScheduleSignaler).notifySchedulerListenersError(
                    eq("Could not set trigger " + batch.get(2).getKey() + " as fired."), any(SchedulerException.class));

            // what Quartz does next
            store.releaseAcquiredTrigger(batch.get(2));
            store.triggeredJobComplete(fired.getTrigger(), fired.getJobDetail(), Trigger.CompletedExecutionInstruction.NOOP);
            assertOnlyIn(RedisTriggerState.WAITING, first);
            assertOnlyIn(RedisTriggerState.WAITING, second);
            assertEquals(0, jedis.scard(schema.blockedJobsSet()).longValue());
            assertFalse(jedis.exists(schema.jobBlockedKey(fired.getJobDetail().getKey())));
        } finally {
            fillAfterFirst = false;
            setMaxMemory("0");
            store.shutdown();
        }
    }

    @Test
    public void acquireRejectedInsideBatchKeepsTheEarlierTrigger() throws Exception {
        RedisJobStore store = storeFillingAfterLock();
        try {
            storeTwoStatefulJobs(store);
            fillAfterFirst = true;
            List<OperableTrigger> acquired = acquireAll(store);
            fillAfterFirst = false;
            setMaxMemory("0");

            assertEquals(1, acquired.size());
            assertEquals(1, jedis.zcard(schema.triggerStateKey(RedisTriggerState.ACQUIRED)).longValue());
            assertOnlyIn(RedisTriggerState.ACQUIRED, schema.triggerHashKey(acquired.get(0).getKey()));
            verify(mockScheduleSignaler).notifySchedulerListenersError(eq("Could not acquire further triggers."), any(SchedulerException.class));
        } finally {
            fillAfterFirst = false;
            setMaxMemory("0");
            store.shutdown();
        }
    }

    private RedisJobStore store;

    /** Fires the acquired trigger while Redis is over maxmemory, then releases it the way Quartz does. */
    private void rejectFireAndRelease(List<OperableTrigger> acquired) throws Exception {
        Date next = acquired.get(0).getNextFireTime();
        String key = schema.triggerHashKey(acquired.get(0).getKey());
        fillAfterLock = true;
        try {
            Exception e = store.triggersFired(acquired).get(0).getException();
            assertTrue(String.valueOf(e), e != null && e.getMessage().contains("OOM"));
        } finally {
            fillAfterLock = false;
            setMaxMemory("0");
        }
        assertOnlyIn(RedisTriggerState.ACQUIRED, key);

        store.releaseAcquiredTrigger(acquired.get(0));
        assertOnlyIn(RedisTriggerState.WAITING, key);
        assertEquals(next.getTime(), jedis.zscore(schema.triggerStateKey(RedisTriggerState.WAITING), key).longValue());
        assertEquals(next, acquired.get(0).getNextFireTime());
    }

    @Test
    public void rejectedOneShotIsReleasedAndFiresLater() throws Exception {
        store = storeFillingAfterLock();
        try {
            JobDetail job = getJobDetail();
            OperableTrigger trigger = (OperableTrigger) TriggerBuilder.newTrigger().withIdentity("once", "g1").forJob(job.getKey())
                    .usingJobData("k", "v").startAt(new Date(System.currentTimeMillis() + 30_000)).build();
            trigger.computeFirstFireTime(null);
            store.storeJobAndTrigger(job, trigger);
            String key = schema.triggerHashKey(trigger.getKey());

            List<OperableTrigger> acquired = acquireAll(store);
            assertEquals(1, acquired.size());
            rejectFireAndRelease(acquired);
            assertEquals(0, ((SimpleTrigger) acquired.get(0)).getTimesTriggered());

            acquired = acquireAll(store);
            assertEquals(1, acquired.size());
            TriggerFiredBundle fired = store.triggersFired(acquired).get(0).getTriggerFiredBundle();
            assertNotNull(fired);
            assertNull(fired.getTrigger().getNextFireTime());
            assertEquals(1, ((SimpleTrigger) fired.getTrigger()).getTimesTriggered());
            assertEquals(acquired.get(0).getFireInstanceId(), fired.getTrigger().getFireInstanceId());
            assertEquals("v", fired.getTrigger().getJobDataMap().getString("k"));
            assertOnlyIn(null, key);

            store.triggeredJobComplete(fired.getTrigger(), fired.getJobDetail(), Trigger.CompletedExecutionInstruction.DELETE_TRIGGER);
            assertNull(store.retrieveTrigger(trigger.getKey()));
        } finally {
            store.shutdown();
        }
    }

    @Test
    public void rejectedRecurringTriggerKeepsItsNextFireTime() throws Exception {
        store = storeFillingAfterLock();
        try {
            store.storeJobAndTrigger(getJobDetail(), trigger());
            List<OperableTrigger> acquired = acquireAll(store);
            assertEquals(1, acquired.size());
            Date next = acquired.get(0).getNextFireTime();
            rejectFireAndRelease(acquired);

            acquired = acquireAll(store);
            assertEquals(1, acquired.size());
            OperableTrigger fired = store.triggersFired(acquired).get(0).getTriggerFiredBundle().getTrigger();
            assertEquals(next, fired.getPreviousFireTime());
            assertTrue(fired.getNextFireTime().after(next));
            assertEquals(fired.getNextFireTime().getTime(),
                    jedis.zscore(schema.triggerStateKey(RedisTriggerState.WAITING), schema.triggerHashKey(fired.getKey())).longValue());
        } finally {
            store.shutdown();
        }
    }

    @Test
    public void completionRejectedAtMaxMemoryReachesTheListeners() throws Exception {
        RedisJobStore store = storeFillingAfterLock();
        JobDetail job = JobBuilder.newJob(TestJobNonConcurrent.class).withIdentity("testJob", "testGroup").build();
        try {
            store.storeJobAndTrigger(job, trigger());
            List<OperableTrigger> acquired = store.acquireNextTriggers(System.currentTimeMillis() + 120_000, 10, 0);
            store.triggersFired(acquired);

            fillAfterLock = true;
            store.triggeredJobComplete(acquired.get(0), job, Trigger.CompletedExecutionInstruction.NOOP);
            verify(mockScheduleSignaler).notifySchedulerListenersError(eq("Could not handle job completion."), any(SchedulerException.class));
        } finally {
            fillAfterLock = false;
            setMaxMemory("0");
            store.shutdown();
        }
    }

    @Test
    public void heartbeatSurvivesAnErrorFromAListener() throws Exception {
        doThrow(new AssertionError("listener failed")).when(mockScheduleSignaler).notifySchedulerListenersError(anyString(), any(SchedulerException.class));
        jobStore.setHeartbeatInterval(100);
        jobStore.schedulerStarted();
        try {
            jedis.del(schema.lastInstanceActiveTime());
            jedis.set(schema.lastInstanceActiveTime(), "broken");
            verify(mockScheduleSignaler, timeout(5000).atLeast(3)).notifySchedulerListenersError(anyString(), any(SchedulerException.class));
        } finally {
            jedis.flushDB();
            jobStore.shutdown();
        }
    }
}
