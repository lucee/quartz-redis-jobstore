package net.joelinn.quartz.jobstore;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.quartz.Calendar;
import org.quartz.*;
import org.quartz.impl.matchers.GroupMatcher;
import org.quartz.impl.matchers.StringMatcher;
import org.quartz.spi.OperableTrigger;
import org.quartz.spi.SchedulerSignaler;
import org.quartz.spi.TriggerFiredBundle;
import org.quartz.spi.TriggerFiredResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.Pipeline;
import redis.clients.jedis.Response;
import redis.clients.jedis.Transaction;
import redis.clients.jedis.exceptions.JedisDataException;
import redis.clients.jedis.params.SetParams;

import java.util.*;

/**
 * Joe Linn
 * 8/22/2015
 */
public class RedisStorage extends AbstractRedisStorage<Jedis> {
    private static final Logger logger = LoggerFactory.getLogger(RedisStorage.class);

    public RedisStorage(RedisJobStoreSchema redisSchema, ObjectMapper mapper, SchedulerSignaler signaler, String schedulerInstanceId, int lockTimeout) {
        super(redisSchema, mapper, signaler, schedulerInstanceId, lockTimeout);
    }

    /**
     * Sends the pipelined commands and throws the first error reply. Pipeline.sync() drops error replies whose
     * response is never read, so a write rejected by Redis (for example OOM at maxmemory) looked successful.
     * Errors of commands inside MULTI ... EXEC are in the list EXEC returns. (LDEV-7233)
     */
    private static void syncChecked(Pipeline pipe) {
        checkReplies(pipe.syncAndReturnAll());
    }

    private static void checkReplies(List<?> replies) {
        for (Object reply : replies) {
            if (reply instanceof JedisDataException) {
                throw (JedisDataException) reply;
            }
            if (reply instanceof List) {
                checkReplies((List<?>) reply);
            }
        }
    }


    /**
     * Remove the given job from Redis
     * @param jobKey the job to be removed
     * @param jedis a thread-safe Redis connection
     * @return true if the job was removed; false if it did not exist
     */
    @Override
    public boolean removeJob(JobKey jobKey, Jedis jedis) throws JobPersistenceException {
        final String jobHashKey = redisSchema.jobHashKey(jobKey);
        final String jobBlockedKey = redisSchema.jobBlockedKey(jobKey);
        final String jobDataMapHashKey = redisSchema.jobDataMapHashKey(jobKey);
        final String jobGroupSetKey = redisSchema.jobGroupSetKey(jobKey);
        final String jobTriggerSetKey = redisSchema.jobTriggersSetKey(jobKey);

        Pipeline pipe = jedis.pipelined();
        // remove the job and any associated data
        Response<Long> delJobHashKeyResponse = pipe.del(jobHashKey);
        // remove the blocked job key
        pipe.del(jobBlockedKey);
        // remove the job's data map
        pipe.del(jobDataMapHashKey);
        // remove the job from the set of all jobs
        pipe.srem(redisSchema.jobsSet(), jobHashKey);
        // remove the job from the set of blocked jobs
        pipe.srem(redisSchema.blockedJobsSet(), jobHashKey);
        // remove the job from its group
        pipe.srem(jobGroupSetKey, jobHashKey);
        // retrieve the keys for all triggers associated with this job, then delete that set
        Response<Set<String>> jobTriggerSetResponse = pipe.smembers(jobTriggerSetKey);
        pipe.del(jobTriggerSetKey);
        Response<Long> jobGroupSetSizeResponse = pipe.scard(jobGroupSetKey);
        syncChecked(pipe);
        if(jobGroupSetSizeResponse.get() == 0){
            // The group now contains no jobs. Remove it from the set of all job groups.
            jedis.srem(redisSchema.jobGroupsSet(), jobGroupSetKey);
        }

        // remove all triggers associated with this job
        pipe = jedis.pipelined();
        for (String triggerHashKey : jobTriggerSetResponse.get()) {
            // get this trigger's TriggerKey
            final TriggerKey triggerKey = redisSchema.triggerKey(triggerHashKey);
            final String triggerGroupSetKey = redisSchema.triggerGroupSetKey(triggerKey);
            unsetTriggerState(triggerHashKey, jedis);
            // remove the trigger from the set of all triggers
            pipe.srem(redisSchema.triggersSet(), triggerHashKey);
            // remove the trigger's group from the set of all trigger groups
            pipe.srem(redisSchema.triggerGroupsSet(), triggerGroupSetKey);
            // remove this trigger from its group
            pipe.srem(triggerGroupSetKey, triggerHashKey);
            // delete the trigger
            pipe.del(triggerHashKey);
        }
        syncChecked(pipe);

        return delJobHashKeyResponse.get() == 1;
    }

    /**
     * Remove (delete) the <code>{@link org.quartz.Trigger}</code> with the given key.
     * @param triggerKey the key of the trigger to be removed
     * @param removeNonDurableJob if true, the job associated with the given trigger will be removed if it is non-durable
     *                            and has no other triggers
     * @param jedis a thread-safe Redis connection
     * @return true if the trigger was found and removed
     */
    @Override
    protected boolean removeTrigger(TriggerKey triggerKey, boolean removeNonDurableJob, Jedis jedis) throws JobPersistenceException, ClassNotFoundException {
        final String triggerHashKey = redisSchema.triggerHashKey(triggerKey);
        final String triggerGroupSetKey = redisSchema.triggerGroupSetKey(triggerKey);

        if(!jedis.exists(triggerHashKey)){
            return false;
        }

        OperableTrigger trigger = retrieveTrigger(triggerKey, jedis);

        final String jobHashKey = redisSchema.jobHashKey(trigger.getJobKey());
        final String jobTriggerSetKey = redisSchema.jobTriggersSetKey(trigger.getJobKey());

        Pipeline pipe = jedis.pipelined();
        // remove the trigger from the set of all triggers
        pipe.srem(redisSchema.triggersSet(), triggerHashKey);
        // remove the trigger from its trigger group set
        pipe.srem(triggerGroupSetKey, triggerHashKey);
        // remove the trigger from the associated job's trigger set
        pipe.srem(jobTriggerSetKey, triggerHashKey);
        syncChecked(pipe);

        if(jedis.scard(triggerGroupSetKey) == 0){
            // The trigger group set is empty. Remove the trigger group from the set of trigger groups.
            jedis.srem(redisSchema.triggerGroupsSet(), triggerGroupSetKey);
        }

        if(removeNonDurableJob){
            pipe = jedis.pipelined();
            Response<Long> jobTriggerSetKeySizeResponse = pipe.scard(jobTriggerSetKey);
            Response<Boolean> jobExistsResponse = pipe.exists(jobHashKey);
            syncChecked(pipe);
            if(jobTriggerSetKeySizeResponse.get() == 0 && jobExistsResponse.get()){
                JobDetail job = retrieveJob(trigger.getJobKey(), jedis);
                if(!job.isDurable()){
                    // Job is not durable and has no remaining triggers. Delete it.
                    removeJob(job.getKey(), jedis);
                    signaler.notifySchedulerListenersJobDeleted(job.getKey());
                }
            }
        }

        if(isNullOrEmpty(trigger.getCalendarName())){
            jedis.srem(redisSchema.calendarTriggersSetKey(trigger.getCalendarName()), triggerHashKey);
        }
        unsetTriggerState(triggerHashKey, jedis);
        jedis.del(triggerHashKey);
        jedis.del(redisSchema.triggerDataMapHashKey(triggerKey));
        return true;
    }

    /**
     * Store a job in Redis
     * @param jobDetail the {@link org.quartz.JobDetail} object to be stored
     * @param replaceExisting if true, any existing job with the same group and name as the given job will be overwritten
     * @param jedis a thread-safe Redis connection
     * @throws org.quartz.ObjectAlreadyExistsException
     */
    @Override
    @SuppressWarnings("unchecked")
    public void storeJob(JobDetail jobDetail, boolean replaceExisting, Jedis jedis) throws ObjectAlreadyExistsException {
        final String jobHashKey = redisSchema.jobHashKey(jobDetail.getKey());
        final String jobDataMapHashKey = redisSchema.jobDataMapHashKey(jobDetail.getKey());
        final String jobGroupSetKey = redisSchema.jobGroupSetKey(jobDetail.getKey());

        if(!replaceExisting && jedis.exists(jobHashKey)){
            throw new ObjectAlreadyExistsException(jobDetail);
        }

        Pipeline pipe = jedis.pipelined();
        pipe.hmset(jobHashKey, (Map<String, String>) mapper.convertValue(jobDetail, new TypeReference<HashMap<String, String>>() {}));
        pipe.del(jobDataMapHashKey);
        if(jobDetail.getJobDataMap() != null && !jobDetail.getJobDataMap().isEmpty()){
            pipe.hmset(jobDataMapHashKey, getStringDataMap(jobDetail.getJobDataMap()));
        }

        pipe.sadd(redisSchema.jobsSet(), jobHashKey);
        pipe.sadd(redisSchema.jobGroupsSet(), jobGroupSetKey);
        pipe.sadd(jobGroupSetKey, jobHashKey);
        syncChecked(pipe);
    }

    /**
     * Store a trigger in redis
     * @param trigger the trigger to be stored
     * @param replaceExisting true if an existing trigger with the same identity should be replaced
     * @param jedis a thread-safe Redis connection
     * @throws JobPersistenceException
     * @throws ObjectAlreadyExistsException
     */
    @Override
    public void storeTrigger(OperableTrigger trigger, boolean replaceExisting, Jedis jedis) throws JobPersistenceException {
        final String triggerHashKey = redisSchema.triggerHashKey(trigger.getKey());
        final String triggerGroupSetKey = redisSchema.triggerGroupSetKey(trigger.getKey());
        final String jobTriggerSetKey = redisSchema.jobTriggersSetKey(trigger.getJobKey());

        if(!(trigger instanceof SimpleTrigger) && !(trigger instanceof CronTrigger)){
            throw new UnsupportedOperationException("Only SimpleTrigger and CronTrigger are supported.");
        }
        final boolean exists = jedis.exists(triggerHashKey);
        if(exists && !replaceExisting){
            throw new ObjectAlreadyExistsException(trigger);
        }

        Map<String, String> triggerMap = mapper.convertValue(trigger, new TypeReference<HashMap<String, String>>() {});
        triggerMap.put(TRIGGER_CLASS, trigger.getClass().getName());

        Pipeline pipe = jedis.pipelined();
        pipe.hmset(triggerHashKey, triggerMap);
        pipe.sadd(redisSchema.triggersSet(), triggerHashKey);
        pipe.sadd(redisSchema.triggerGroupsSet(), triggerGroupSetKey);
        pipe.sadd(triggerGroupSetKey, triggerHashKey);
        pipe.sadd(jobTriggerSetKey, triggerHashKey);
        if(trigger.getCalendarName() != null && !trigger.getCalendarName().isEmpty()){
            final String calendarTriggersSetKey = redisSchema.calendarTriggersSetKey(trigger.getCalendarName());
            pipe.sadd(calendarTriggersSetKey, triggerHashKey);
        }
        if (trigger.getJobDataMap() != null && !trigger.getJobDataMap().isEmpty()) {
            final String triggerDataMapHashKey = redisSchema.triggerDataMapHashKey(trigger.getKey());
            pipe.hmset(triggerDataMapHashKey, getStringDataMap(trigger.getJobDataMap()));
        }
        syncChecked(pipe);

        // An existing state is not cleared here: setTriggerState() below replaces it in one atomic step, so a
        // rejected write leaves the trigger in its old state instead of in none (LDEV-7233).
        pipe = jedis.pipelined();
        Response<Boolean> triggerPausedResponse = pipe.sismember(redisSchema.pausedTriggerGroupsSet(), triggerGroupSetKey);
        Response<Boolean> jobPausedResponse = pipe.sismember(redisSchema.pausedJobGroupsSet(), redisSchema.jobGroupSetKey(trigger.getJobKey()));
        syncChecked(pipe);
        final String jobHashKey = redisSchema.jobHashKey(trigger.getJobKey());
        final long nextFireTime = trigger.getNextFireTime() != null ? trigger.getNextFireTime().getTime() : -1;
        if (triggerPausedResponse.get() || jobPausedResponse.get()){
            if (isBlockedJob(jobHashKey, jedis)) {
                setTriggerState(RedisTriggerState.PAUSED_BLOCKED, (double) nextFireTime, triggerHashKey, jedis);
            } else {
                setTriggerState(RedisTriggerState.PAUSED, (double) nextFireTime, triggerHashKey, jedis);
            }
        } else if(trigger.getNextFireTime() != null){
            if (isBlockedJob(jobHashKey, jedis)) {
                setTriggerState(RedisTriggerState.BLOCKED, nextFireTime, triggerHashKey, jedis);
            } else {
                setTriggerState(RedisTriggerState.WAITING, (double) trigger.getNextFireTime().getTime(), triggerHashKey, jedis);
            }
        }
        else if(exists){
            // no next fire time: the trigger has no state
            unsetTriggerState(triggerHashKey, jedis);
        }
    }

    /**
     * Unsets the state of the given trigger key by removing the trigger from all trigger state sets.
     * @param triggerHashKey the redis key of the desired trigger hash
     * @param jedis a thread-safe Redis connection
     * @return true if the trigger was removed, false if the trigger was stateless
     * @throws org.quartz.JobPersistenceException if the unset operation failed
     */
    /**
     * Queue the atomic change of the state of a trigger (MULTI ... EXEC) on a pipeline, nothing is sent before the pipeline
     * is synced: the trigger is removed from all state sets, added to the new one (none if state is null) and its owner
     * marker (trigger lock) is set or removed. Optional fields of the trigger hash are written in the same step.
     * @return the response of the ZADD, null if state is null
     */
    private Response<Long> queueTriggerState(Pipeline pipe, RedisTriggerState state, double score, String triggerHashKey, boolean lock, Map<String, String> hashFields) {
        final String lockKey = redisSchema.triggerLockKey(redisSchema.triggerKey(triggerHashKey));
        pipe.multi();
        if (hashFields != null && !hashFields.isEmpty()) {
            pipe.hset(triggerHashKey, hashFields);
        }
        for (RedisTriggerState s : RedisTriggerState.values()) {
            pipe.zrem(redisSchema.triggerStateKey(s), triggerHashKey);
        }
        Response<Long> added = null;
        if (state != null) {
            added = pipe.zadd(redisSchema.triggerStateKey(state), score, triggerHashKey);
        }
        if (lock && state != null) {
            pipe.set(lockKey, schedulerInstanceId, SetParams.setParams().px(TRIGGER_LOCK_TIMEOUT));
        } else {
            pipe.del(lockKey);
        }
        pipe.exec();
        return added;
    }

    /**
     * Set the state of a trigger in one atomic step (MULTI/EXEC, one round trip): it is removed from all state sets, added
     * to the new one and its owner marker (trigger lock) is set or removed. Before, this took several steps, a scheduler
     * which stopped in between left the trigger in no state set, where nothing finds it again.
     */
    @Override
    public boolean setTriggerState(final RedisTriggerState state, final double score, final String triggerHashKey, final boolean lock, Jedis jedis) throws JobPersistenceException {
        if (state == null) {
            return false;
        }
        final Pipeline pipe = jedis.pipelined();
        final Response<Long> added = queueTriggerState(pipe, state, score, triggerHashKey, lock, null);
        syncChecked(pipe);
        return added.get() == 1;
    }

    @Override
    public boolean setTriggerState(final RedisTriggerState state, final double score, final String triggerHashKey, Jedis jedis) throws JobPersistenceException {
        return setTriggerState(state, score, triggerHashKey, false, jedis);
    }

    private static final String DELETE_IF_EQUALS = "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end";

    /** compare and delete in one request */
    @Override
    protected boolean deleteIfEquals(String key, String value, Jedis jedis) {
        final Object result = jedis.eval(DELETE_IF_EQUALS, 1, key, value);
        return result instanceof Long && (Long) result == 1L;
    }

    /** number of triggers/jobs read per pipeline, to bound the size of a single request/response */
    private static final int BULK_CHUNK_SIZE = 500;

    /**
     * Read all triggers, their jobs and their states using a handful of pipelined requests instead of
     * several requests per trigger.
     */
    @Override
    public List<TriggerDetails> getAllTriggerDetails(Jedis jedis) throws JobPersistenceException {
        // 1. trigger keys and the state of every trigger (one pipeline: 1 SMEMBERS + one ZRANGE per state)
        final RedisTriggerState[] states = RedisTriggerState.values();
        final Pipeline statePipe = jedis.pipelined();
        final Response<Set<String>> triggerKeysResponse = statePipe.smembers(redisSchema.triggersSet());
        final List<Response<Set<String>>> stateMembers = new ArrayList<>(states.length);
        for (RedisTriggerState state : states) {
            stateMembers.add(statePipe.zrange(redisSchema.triggerStateKey(state), 0, -1));
        }
        syncChecked(statePipe);
        final Map<String, Trigger.TriggerState> stateByTrigger = new HashMap<>();
        for (int i = 0; i < states.length; i++) {
            for (String triggerHashKey : stateMembers.get(i).get()) {
                // same precedence as getTriggerState(): the first state in enum order wins
                if (!stateByTrigger.containsKey(triggerHashKey)) {
                    stateByTrigger.put(triggerHashKey, states[i].getTriggerState());
                }
            }
        }

        // 2. triggers (hash + data map)
        final List<String> triggerHashKeys = new ArrayList<>(triggerKeysResponse.get());
        final Map<String, OperableTrigger> triggers = new HashMap<>(triggerHashKeys.size());
        for (int from = 0; from < triggerHashKeys.size(); from += BULK_CHUNK_SIZE) {
            final List<String> chunk = triggerHashKeys.subList(from, Math.min(from + BULK_CHUNK_SIZE, triggerHashKeys.size()));
            final Pipeline pipe = jedis.pipelined();
            final List<Response<Map<String, String>>> hashes = new ArrayList<>(chunk.size());
            final List<Response<Map<String, String>>> dataMaps = new ArrayList<>(chunk.size());
            for (String triggerHashKey : chunk) {
                final TriggerKey triggerKey = redisSchema.triggerKey(triggerHashKey);
                hashes.add(pipe.hgetAll(triggerHashKey));
                dataMaps.add(pipe.hgetAll(redisSchema.triggerDataMapHashKey(triggerKey)));
            }
            syncChecked(pipe);
            for (int i = 0; i < chunk.size(); i++) {
                final Map<String, String> triggerMap = hashes.get(i).get();
                if (triggerMap == null || triggerMap.isEmpty()) {
                    continue; // removed while we were reading
                }
                triggers.put(chunk.get(i), buildTrigger(triggerMap, dataMaps.get(i).get()));
            }
        }

        // 3. jobs (hash + data map), each job once
        final List<JobKey> jobKeys = new ArrayList<>();
        final Set<JobKey> seen = new HashSet<>();
        for (OperableTrigger trigger : triggers.values()) {
            if (seen.add(trigger.getJobKey())) {
                jobKeys.add(trigger.getJobKey());
            }
        }
        final Map<JobKey, JobDetail> jobs = new HashMap<>(jobKeys.size());
        for (int from = 0; from < jobKeys.size(); from += BULK_CHUNK_SIZE) {
            final List<JobKey> chunk = jobKeys.subList(from, Math.min(from + BULK_CHUNK_SIZE, jobKeys.size()));
            final Pipeline pipe = jedis.pipelined();
            final List<Response<Map<String, String>>> hashes = new ArrayList<>(chunk.size());
            final List<Response<Map<String, String>>> dataMaps = new ArrayList<>(chunk.size());
            for (JobKey jobKey : chunk) {
                hashes.add(pipe.hgetAll(redisSchema.jobHashKey(jobKey)));
                dataMaps.add(pipe.hgetAll(redisSchema.jobDataMapHashKey(jobKey)));
            }
            syncChecked(pipe);
            for (int i = 0; i < chunk.size(); i++) {
                final Map<String, String> jobMap = hashes.get(i).get();
                if (jobMap == null || jobMap.isEmpty()) {
                    continue; // job does not exist
                }
                jobs.put(chunk.get(i), buildJob(chunk.get(i), jobMap, dataMaps.get(i).get()));
            }
        }

        // 4. assemble
        final List<TriggerDetails> result = new ArrayList<>(triggers.size());
        for (Map.Entry<String, OperableTrigger> entry : triggers.entrySet()) {
            Trigger.TriggerState state = stateByTrigger.get(entry.getKey());
            result.add(new TriggerDetails(entry.getValue(), jobs.get(entry.getValue().getJobKey()),
                    state != null ? state : Trigger.TriggerState.NONE));
        }
        return result;
    }

    /**
     * Read two hashes in a single round trip using a pipeline.
     */
    @Override
    protected List<Map<String, String>> hgetAllTwo(String firstKey, String secondKey, Jedis jedis) {
        Pipeline pipe = jedis.pipelined();
        Response<Map<String, String>> first = pipe.hgetAll(firstKey);
        Response<Map<String, String>> second = pipe.hgetAll(secondKey);
        syncChecked(pipe);
        List<Map<String, String>> result = new ArrayList<>(2);
        result.add(first.get());
        result.add(second.get());
        return result;
    }

    @Override
    public boolean unsetTriggerState(final String triggerHashKey, Jedis jedis) throws JobPersistenceException {
        boolean removed = false;
        Pipeline pipe = jedis.pipelined();
        List<Response<Long>> responses = new ArrayList<>(RedisTriggerState.values().length);
        for (RedisTriggerState state : RedisTriggerState.values()) {
            responses.add(pipe.zrem(redisSchema.triggerStateKey(state), triggerHashKey));
        }
        syncChecked(pipe);
        for (Response<Long> response : responses) {
            removed = response.get() == 1;
            if(removed){
                jedis.del(redisSchema.triggerLockKey(redisSchema.triggerKey(triggerHashKey)));
                break;
            }
        }
        return removed;
    }

    /**
     * Store a {@link org.quartz.Calendar}
     * @param name the name of the calendar
     * @param calendar the calendar object to be stored
     * @param replaceExisting if true, any existing calendar with the same name will be overwritten
     * @param updateTriggers if true, any existing triggers associated with the calendar will be updated
     * @param jedis a thread-safe Redis connection
     * @throws JobPersistenceException
     */
    @Override
    public void storeCalendar(String name, Calendar calendar, boolean replaceExisting, boolean updateTriggers, Jedis jedis) throws JobPersistenceException{
        final String calendarHashKey = redisSchema.calendarHashKey(name);
        if(!replaceExisting && jedis.exists(calendarHashKey)){
            throw new ObjectAlreadyExistsException(String.format("Calendar with key %s already exists.", calendarHashKey));
        }
        Map<String, String> calendarMap = new HashMap<>();
        calendarMap.put(CALENDAR_CLASS, calendar.getClass().getName());
        try {
            calendarMap.put(CALENDAR_JSON, mapper.writeValueAsString(calendar));
        } catch (JsonProcessingException e) {
            throw new JobPersistenceException("Unable to serialize calendar.", e);
        }

        Pipeline pipe = jedis.pipelined();
        pipe.hmset(calendarHashKey, calendarMap);
        pipe.sadd(redisSchema.calendarsSet(), calendarHashKey);
        syncChecked(pipe);

        if(updateTriggers){
            final String calendarTriggersSetKey = redisSchema.calendarTriggersSetKey(name);
            Set<String> triggerHashKeys = jedis.smembers(calendarTriggersSetKey);
            for (String triggerHashKey : triggerHashKeys) {
                OperableTrigger trigger = retrieveTrigger(redisSchema.triggerKey(triggerHashKey), jedis);
                long removed = jedis.zrem(redisSchema.triggerStateKey(RedisTriggerState.WAITING), triggerHashKey);
                trigger.updateWithNewCalendar(calendar, misfireThreshold);
                if(removed == 1){
                    setTriggerState(RedisTriggerState.WAITING, (double) trigger.getNextFireTime().getTime(), triggerHashKey, jedis);
                }
            }
        }
    }

    /**
     * Remove (delete) the <code>{@link org.quartz.Calendar}</code> with the given name.
     * @param calendarName the name of the calendar to be removed
     * @param jedis a thread-safe Redis connection
     * @return true if a calendar with the given name was found and removed
     */
    @Override
    public boolean removeCalendar(String calendarName, Jedis jedis) throws JobPersistenceException {
        final String calendarTriggersSetKey = redisSchema.calendarTriggersSetKey(calendarName);

        if(jedis.scard(calendarTriggersSetKey) > 0){
            throw new JobPersistenceException(String.format("There are triggers pointing to calendar %s, so it cannot be removed.", calendarName));
        }
        final String calendarHashKey = redisSchema.calendarHashKey(calendarName);
        Pipeline pipe = jedis.pipelined();
        Response<Long> deleteResponse = pipe.del(calendarHashKey);
        pipe.srem(redisSchema.calendarsSet(), calendarHashKey);
        syncChecked(pipe);

        return deleteResponse.get() == 1;
    }

    /**
     * Get the keys of all of the <code>{@link org.quartz.Job}</code> s that have the given group name.
     * @param matcher the matcher with which to compare group names
     * @param jedis a thread-safe Redis connection
     * @return the set of all JobKeys which have the given group name
     */
    @Override
    public Set<JobKey> getJobKeys(GroupMatcher<JobKey> matcher, Jedis jedis){
        Set<JobKey> jobKeys = new HashSet<>();
        if(matcher.getCompareWithOperator() == StringMatcher.StringOperatorName.EQUALS){
            final String jobGroupSetKey = redisSchema.jobGroupSetKey(new JobKey("", matcher.getCompareToValue()));
            final Set<String> jobs = jedis.smembers(jobGroupSetKey);
            if(jobs != null){
                for (final String job : jobs) {
                    jobKeys.add(redisSchema.jobKey(job));
                }
            }
        }
        else{
            List<Response<Set<String>>> jobGroups = new ArrayList<>();
            Pipeline pipe = jedis.pipelined();
            for (final String jobGroupSetKey : jedis.smembers(redisSchema.jobGroupsSet())) {
                if(matcher.getCompareWithOperator().evaluate(redisSchema.jobGroup(jobGroupSetKey), matcher.getCompareToValue())){
                    jobGroups.add(pipe.smembers(jobGroupSetKey));
                }
            }
            syncChecked(pipe);
            for (Response<Set<String>> jobGroup : jobGroups) {
                if(jobGroup.get() != null){
                    for (final String job : jobGroup.get()) {
                        jobKeys.add(redisSchema.jobKey(job));
                    }
                }
            }
        }
        return jobKeys;
    }

    /**
     * Get the names of all of the <code>{@link org.quartz.Trigger}</code> s that have the given group name.
     * @param matcher the matcher with which to compare group names
     * @param jedis a thread-safe Redis connection
     * @return the set of all TriggerKeys which have the given group name
     */
    @Override
    public Set<TriggerKey> getTriggerKeys(GroupMatcher<TriggerKey> matcher, Jedis jedis){
        Set<TriggerKey> triggerKeys = new HashSet<>();
        if(matcher.getCompareWithOperator() == StringMatcher.StringOperatorName.EQUALS){
            final String triggerGroupSetKey = redisSchema.triggerGroupSetKey(new TriggerKey("", matcher.getCompareToValue()));
            final Set<String> triggers = jedis.smembers(triggerGroupSetKey);
            if(triggers != null){
                for (final String trigger : triggers) {
                    triggerKeys.add(redisSchema.triggerKey(trigger));
                }
            }
        }
        else{
            List<Response<Set<String>>> triggerGroups = new ArrayList<>();
            Pipeline pipe = jedis.pipelined();
            for (final String triggerGroupSetKey : jedis.smembers(redisSchema.triggerGroupsSet())) {
                if(matcher.getCompareWithOperator().evaluate(redisSchema.triggerGroup(triggerGroupSetKey), matcher.getCompareToValue())){
                    triggerGroups.add(pipe.smembers(triggerGroupSetKey));
                }
            }
            syncChecked(pipe);
            for (Response<Set<String>> triggerGroup : triggerGroups) {
                if(triggerGroup.get() != null){
                    for (final String trigger : triggerGroup.get()) {
                        triggerKeys.add(redisSchema.triggerKey(trigger));
                    }
                }
            }
        }
        return triggerKeys;
    }

    /**
     * Get the current state of the identified <code>{@link org.quartz.Trigger}</code>.
     * @param triggerKey the key of the desired trigger
     * @param jedis a thread-safe Redis connection
     * @return the state of the trigger
     */
    @Override
    public Trigger.TriggerState getTriggerState(TriggerKey triggerKey, Jedis jedis){
        final String triggerHashKey = redisSchema.triggerHashKey(triggerKey);
        Pipeline pipe = jedis.pipelined();
        Map<RedisTriggerState, Response<Double>> scores = new HashMap<>(RedisTriggerState.values().length);
        for (RedisTriggerState redisTriggerState : RedisTriggerState.values()) {
            scores.put(redisTriggerState, pipe.zscore(redisSchema.triggerStateKey(redisTriggerState), triggerHashKey));
        }
        syncChecked(pipe);
        for (Map.Entry<RedisTriggerState, Response<Double>> entry : scores.entrySet()) {
            if(entry.getValue().get() != null){
                return entry.getKey().getTriggerState();
            }
        }
        return Trigger.TriggerState.NONE;
    }

    /**
     * Pause the trigger with the given key
     * @param triggerKey the key of the trigger to be paused
     * @param jedis a thread-safe Redis connection
     * @throws JobPersistenceException if the desired trigger does not exist
     */
    @Override
    public void pauseTrigger(TriggerKey triggerKey, Jedis jedis) throws JobPersistenceException {
        final String triggerHashKey = redisSchema.triggerHashKey(triggerKey);
        Pipeline pipe = jedis.pipelined();
        Response<Boolean> exists = pipe.exists(triggerHashKey);
        Response<Double> completedScore = pipe.zscore(redisSchema.triggerStateKey(RedisTriggerState.COMPLETED), triggerHashKey);
        Response<String> nextFireTimeResponse = pipe.hget(triggerHashKey, TRIGGER_NEXT_FIRE_TIME);
        Response<Double> blockedScore = pipe.zscore(redisSchema.triggerStateKey(RedisTriggerState.BLOCKED), triggerHashKey);
        syncChecked(pipe);

        if(!exists.get()){
            return;
        }
        if(completedScore.get() != null){
            // doesn't make sense to pause a completed trigger
            return;
        }

        final long nextFireTime = nextFireTimeResponse.get() == null
                || nextFireTimeResponse.get().isEmpty() ? -1 : Long.parseLong(nextFireTimeResponse.get());
        if(blockedScore.get() != null){
            setTriggerState(RedisTriggerState.PAUSED_BLOCKED, (double) nextFireTime, triggerHashKey, jedis);
        }
        else{
            setTriggerState(RedisTriggerState.PAUSED, (double) nextFireTime, triggerHashKey, jedis);
        }
    }

    /**
     * Pause all of the <code>{@link org.quartz.Trigger}s</code> in the given group.
     * @param matcher matcher for the trigger groups to be paused
     * @param jedis a thread-safe Redis connection
     * @return a collection of names of trigger groups which were matched and paused
     * @throws JobPersistenceException
     */
    @Override
    public Collection<String> pauseTriggers(GroupMatcher<TriggerKey> matcher, Jedis jedis) throws JobPersistenceException {
        Set<String> pausedTriggerGroups = new HashSet<>();
        if(matcher.getCompareWithOperator() == StringMatcher.StringOperatorName.EQUALS){
            final String triggerGroupSetKey = redisSchema.triggerGroupSetKey(new TriggerKey("", matcher.getCompareToValue()));
            final long addResult = jedis.sadd(redisSchema.pausedTriggerGroupsSet(), triggerGroupSetKey);
            if(addResult > 0){
                for (final String trigger : jedis.smembers(triggerGroupSetKey)) {
                    pauseTrigger(redisSchema.triggerKey(trigger), jedis);
                }
                pausedTriggerGroups.add(redisSchema.triggerGroup(triggerGroupSetKey));
            }
        }
        else{
            Map<String, Response<Set<String>>> triggerGroups = new HashMap<>();
            Pipeline pipe = jedis.pipelined();
            for (final String triggerGroupSetKey : jedis.smembers(redisSchema.triggerGroupsSet())) {
                if(matcher.getCompareWithOperator().evaluate(redisSchema.triggerGroup(triggerGroupSetKey), matcher.getCompareToValue())){
                    triggerGroups.put(triggerGroupSetKey, pipe.smembers(triggerGroupSetKey));
                }
            }
            syncChecked(pipe);
            for (final Map.Entry<String, Response<Set<String>>> entry : triggerGroups.entrySet()) {
                if(jedis.sadd(redisSchema.pausedJobGroupsSet(), entry.getKey()) > 0){
                    // This trigger group was not paused. Pause it now.
                    pausedTriggerGroups.add(redisSchema.triggerGroup(entry.getKey()));
                    for (final String triggerHashKey : entry.getValue().get()) {
                        pauseTrigger(redisSchema.triggerKey(triggerHashKey), jedis);
                    }
                }
            }
        }
        return pausedTriggerGroups;
    }

    /**
     * Pause all of the <code>{@link org.quartz.Job}s</code> in the given group - by pausing all of their
     * <code>Trigger</code>s.
     * @param groupMatcher the mather which will determine which job group should be paused
     * @param jedis a thread-safe Redis connection
     * @return a collection of names of job groups which have been paused
     * @throws JobPersistenceException
     */
    @Override
    public Collection<String> pauseJobs(GroupMatcher<JobKey> groupMatcher, Jedis jedis) throws JobPersistenceException {
        Set<String> pausedJobGroups = new HashSet<>();
        if(groupMatcher.getCompareWithOperator() == StringMatcher.StringOperatorName.EQUALS){
            final String jobGroupSetKey = redisSchema.jobGroupSetKey(new JobKey("", groupMatcher.getCompareToValue()));
            if(jedis.sadd(redisSchema.pausedJobGroupsSet(), jobGroupSetKey) > 0){
                pausedJobGroups.add(redisSchema.jobGroup(jobGroupSetKey));
                for (String job : jedis.smembers(jobGroupSetKey)) {
                    pauseJob(redisSchema.jobKey(job), jedis);
                }
            }
        }
        else{
            Map<String, Response<Set<String>>> jobGroups = new HashMap<>();
            Pipeline pipe = jedis.pipelined();
            for (final String jobGroupSetKey : jedis.smembers(redisSchema.jobGroupsSet())) {
                if(groupMatcher.getCompareWithOperator().evaluate(redisSchema.jobGroup(jobGroupSetKey), groupMatcher.getCompareToValue())){
                    jobGroups.put(jobGroupSetKey, pipe.smembers(jobGroupSetKey));
                }
            }
            syncChecked(pipe);
            for (final Map.Entry<String, Response<Set<String>>> entry : jobGroups.entrySet()) {
                if(jedis.sadd(redisSchema.pausedJobGroupsSet(), entry.getKey()) > 0){
                    // This job group was not already paused. Pause it now.
                    pausedJobGroups.add(redisSchema.jobGroup(entry.getKey()));
                    for (final String jobHashKey : entry.getValue().get()) {
                        pauseJob(redisSchema.jobKey(jobHashKey), jedis);
                    }
                }
            }
        }
        return pausedJobGroups;
    }

    /**
     * Resume (un-pause) a {@link org.quartz.Trigger}
     * @param triggerKey the key of the trigger to be resumed
     * @param jedis a thread-safe Redis connection
     */
    @Override
    public void resumeTrigger(TriggerKey triggerKey, Jedis jedis) throws JobPersistenceException {
        final String triggerHashKey = redisSchema.triggerHashKey(triggerKey);
        Pipeline pipe = jedis.pipelined();
        Response<Boolean> exists = pipe.sismember(redisSchema.triggersSet(), triggerHashKey);
        Response<Double> isPaused = pipe.zscore(redisSchema.triggerStateKey(RedisTriggerState.PAUSED), triggerHashKey);
        Response<Double> isPausedBlocked = pipe.zscore(redisSchema.triggerStateKey(RedisTriggerState.PAUSED_BLOCKED), triggerHashKey);
        syncChecked(pipe);

        if(!exists.get()){
            // Trigger does not exist.  Nothing to do.
            return;
        }
        if(isPaused.get() == null && isPausedBlocked.get() == null){
            // Trigger is not paused. Nothing to do.
            return;
        }
        OperableTrigger trigger = retrieveTrigger(triggerKey, jedis);
        final String jobHashKey = redisSchema.jobHashKey(trigger.getJobKey());
        final Date nextFireTime = trigger.getNextFireTime();

        if(nextFireTime != null){
            if(isBlockedJob(jobHashKey, jedis)){
                setTriggerState(RedisTriggerState.BLOCKED, (double) nextFireTime.getTime(), triggerHashKey, jedis);
            }
            else{
                setTriggerState(RedisTriggerState.WAITING, (double) nextFireTime.getTime(), triggerHashKey, jedis);
            }
        }
        applyMisfire(trigger, jedis);
    }

    /**
     * Resume (un-pause) all of the <code>{@link org.quartz.Trigger}s</code> in the given group.
     * @param matcher matcher for the trigger groups to be resumed
     * @param jedis a thread-safe Redis connection
     * @return the names of trigger groups which were resumed
     */
    @Override
    public Collection<String> resumeTriggers(GroupMatcher<TriggerKey> matcher, Jedis jedis) throws JobPersistenceException {
        Set<String> resumedTriggerGroups = new HashSet<>();
        if (matcher.getCompareWithOperator() == StringMatcher.StringOperatorName.EQUALS) {
            final String triggerGroupSetKey = redisSchema.triggerGroupSetKey(new TriggerKey("", matcher.getCompareToValue()));
            Pipeline pipe = jedis.pipelined();
            pipe.srem(redisSchema.pausedJobGroupsSet(), triggerGroupSetKey);
            Response<Set<String>> triggerHashKeysResponse = pipe.smembers(triggerGroupSetKey);
            syncChecked(pipe);
            for (String triggerHashKey : triggerHashKeysResponse.get()) {
                OperableTrigger trigger = retrieveTrigger(redisSchema.triggerKey(triggerHashKey), jedis);
                resumeTrigger(trigger.getKey(), jedis);
                resumedTriggerGroups.add(trigger.getKey().getGroup());
            }
        }
        else {
            for (final String triggerGroupSetKey : jedis.smembers(redisSchema.triggerGroupsSet())) {
                if(matcher.getCompareWithOperator().evaluate(redisSchema.triggerGroup(triggerGroupSetKey), matcher.getCompareToValue())){
                    resumedTriggerGroups.addAll(resumeTriggers(GroupMatcher.triggerGroupEquals(redisSchema.triggerGroup(triggerGroupSetKey)), jedis));
                }
            }
        }
        return resumedTriggerGroups;
    }

    /**
     * Resume (un-pause) all of the <code>{@link org.quartz.Job}s</code> in the given group.
     * @param matcher the matcher with which to compare job group names
     * @param jedis a thread-safe Redis connection
     * @return the set of job groups which were matched and resumed
     */
    @Override
    public Collection<String> resumeJobs(GroupMatcher<JobKey> matcher, Jedis jedis) throws JobPersistenceException {
        Set<String> resumedJobGroups = new HashSet<>();
        if (matcher.getCompareWithOperator() == StringMatcher.StringOperatorName.EQUALS) {
            final String jobGroupSetKey = redisSchema.jobGroupSetKey(new JobKey("", matcher.getCompareToValue()));
            Pipeline pipe = jedis.pipelined();
            Response<Long> unpauseResponse = pipe.srem(redisSchema.pausedJobGroupsSet(), jobGroupSetKey);
            Response<Set<String>> jobsResponse = pipe.smembers(jobGroupSetKey);
            syncChecked(pipe);
            if(unpauseResponse.get() > 0){
                resumedJobGroups.add(redisSchema.jobGroup(jobGroupSetKey));
            }
            for (String job : jobsResponse.get()) {
                resumeJob(redisSchema.jobKey(job), jedis);
            }
        }
        else{
            for (final String jobGroupSetKey : jedis.smembers(redisSchema.jobGroupsSet())) {
                if(matcher.getCompareWithOperator().evaluate(redisSchema.jobGroup(jobGroupSetKey), matcher.getCompareToValue())){
                    resumedJobGroups.addAll(resumeJobs(GroupMatcher.jobGroupEquals(redisSchema.jobGroup(jobGroupSetKey)), jedis));
                }
            }
        }
        return resumedJobGroups;
    }

    /**
     * Inform the <code>JobStore</code> that the scheduler is now firing the
     * given <code>Trigger</code> (executing its associated <code>Job</code>),
     * that it had previously acquired (reserved).
     * @param triggers a list of triggers
     * @param jedis a thread-safe Redis connection
     * @return may return null if all the triggers or their calendars no longer exist, or
     * if the trigger was not successfully put into the 'executing'
     * state.  Preference is to return an empty list if none of the triggers
     * could be fired.
     */
    @Override
    public List<TriggerFiredResult> triggersFired(List<OperableTrigger> triggers, Jedis jedis) throws JobPersistenceException, ClassNotFoundException {
        List<TriggerFiredResult> results = new ArrayList<>();
        for (OperableTrigger trigger : triggers) {
            final String triggerHashKey = redisSchema.triggerHashKey(trigger.getKey());
            final JobKey jobKey = trigger.getJobKey();
            final String jobHashKey = redisSchema.jobHashKey(jobKey);
            logger.debug(String.format("Trigger %s fired.", triggerHashKey));
            // everything which is read, in one request: the trigger, its job and the triggers of the job
            Pipeline pipe = jedis.pipelined();
            Response<Boolean> triggerExistsResponse = pipe.exists(triggerHashKey);
            Response<Double> triggerAcquiredResponse = pipe.zscore(redisSchema.triggerStateKey(RedisTriggerState.ACQUIRED), triggerHashKey);
            Response<Map<String, String>> jobResponse = pipe.hgetAll(jobHashKey);
            Response<Map<String, String>> jobDataResponse = pipe.hgetAll(redisSchema.jobDataMapHashKey(jobKey));
            Response<Set<String>> jobTriggersResponse = pipe.smembers(redisSchema.jobTriggersSetKey(jobKey));
            syncChecked(pipe);
            if(!triggerExistsResponse.get() || triggerAcquiredResponse.get() == null){
                // the trigger does not exist or the trigger is not acquired
                if(!triggerExistsResponse.get()){
                    logger.debug(String.format("Trigger %s does not exist.", triggerHashKey));
                }
                else{
                    logger.debug(String.format("Trigger %s was not acquired.", triggerHashKey));
                }
                continue;
            }
            Calendar calendar = null;
            final String calendarName = trigger.getCalendarName();
            if(calendarName != null){
                calendar = retrieveCalendar(calendarName, jedis);
                if(calendar == null){
                    continue;
                }
            }

            final Date previousFireTime = trigger.getPreviousFireTime();
            trigger.triggered(calendar);

            final Date nextFireDate = trigger.getNextFireTime();
            final long nextFireTime = nextFireDate != null ? nextFireDate.getTime() : 0;
            final Map<String, String> fireTimes = new HashMap<>(4);
            // no next fire is stored as an empty string, the same way a one-shot is stored after it has fired
            fireTimes.put(TRIGGER_NEXT_FIRE_TIME, nextFireDate != null ? Long.toString(nextFireTime) : "");
            fireTimes.put(TRIGGER_PREVIOUS_FIRE_TIME, Long.toString(System.currentTimeMillis()));
            if (trigger instanceof SimpleTrigger) {
                fireTimes.put(TRIGGER_TIMES_TRIGGERED, Integer.toString(((SimpleTrigger) trigger).getTimesTriggered()));
            }

            final Map<String, String> jobMap = jobResponse.get();
            final JobDetail job = jobMap == null || jobMap.isEmpty() ? null : buildJob(jobKey, jobMap, jobDataResponse.get());
            if (job == null) {
                // the job is gone: release the trigger, it cannot fire
                logger.debug(String.format("Job %s of trigger %s does not exist.", jobHashKey, triggerHashKey));
                pipe = jedis.pipelined();
                queueTriggerState(pipe, nextFireDate != null ? RedisTriggerState.WAITING : null, nextFireTime, triggerHashKey, false, fireTimes);
                syncChecked(pipe);
                continue;
            }
            final TriggerFiredBundle triggerFiredBundle = new TriggerFiredBundle(job, trigger, calendar, false, new Date(), previousFireTime, previousFireTime, nextFireDate);

            if (!isJobConcurrentExecutionDisallowed(job.getJobClass())) {
                // next fire time, previous fire time and the state WAITING (or no state if there is no next fire time) in one step
                pipe = jedis.pipelined();
                queueTriggerState(pipe, nextFireDate != null ? RedisTriggerState.WAITING : null, nextFireTime, triggerHashKey, false, fireTimes);
                syncChecked(pipe);
            }
            else {
                // a job for which concurrent execution is disallowed: its triggers are blocked while it runs
                if (logger.isTraceEnabled()) {
                    logger.trace("Firing trigger " + trigger.getKey() + " for job " + job.getKey() + " for which concurrent execution is disallowed. Adding job to blocked jobs set.");
                }
                // the state of the other triggers of the job, in one request
                final Map<String, Response<Double>> waiting = new LinkedHashMap<>();
                final Map<String, Response<Double>> paused = new HashMap<>();
                pipe = jedis.pipelined();
                for (String siblingHashKey : jobTriggersResponse.get()) {
                    if (!siblingHashKey.equals(triggerHashKey)) {
                        waiting.put(siblingHashKey, pipe.zscore(redisSchema.triggerStateKey(RedisTriggerState.WAITING), siblingHashKey));
                        paused.put(siblingHashKey, pipe.zscore(redisSchema.triggerStateKey(RedisTriggerState.PAUSED), siblingHashKey));
                    }
                }
                syncChecked(pipe);

                // and all changes in one request. The fired trigger goes from ACQUIRED straight to BLOCKED (before: via WAITING,
                // where another scheduler could acquire it before it was blocked). A trigger with no further fire is
                // taken out of ACQUIRED entirely: leaving it there, with the old next fire time, is what made orphan
                // recovery run a stateful one-shot again.
                pipe = jedis.pipelined();
                if (nextFireDate != null) {
                    queueTriggerState(pipe, RedisTriggerState.BLOCKED, nextFireTime, triggerHashKey, true, fireTimes);
                } else {
                    queueTriggerState(pipe, null, 0, triggerHashKey, false, fireTimes);
                }
                for (Map.Entry<String, Response<Double>> sibling : waiting.entrySet()) {
                    final Double waitingScore = sibling.getValue().get();
                    if (waitingScore != null) {
                        queueTriggerState(pipe, RedisTriggerState.BLOCKED, waitingScore, sibling.getKey(), true, null);
                    } else {
                        final Double pausedScore = paused.get(sibling.getKey()).get();
                        if (pausedScore != null) {
                            queueTriggerState(pipe, RedisTriggerState.PAUSED_BLOCKED, pausedScore, sibling.getKey(), true, null);
                        }
                    }
                }
                pipe.set(redisSchema.jobBlockedKey(job.getKey()), schedulerInstanceId);
                pipe.sadd(redisSchema.blockedJobsSet(), jobHashKey);
                syncChecked(pipe);
            }

            results.add(new TriggerFiredResult(triggerFiredBundle));
        }
        return results;
    }

    /**
     * Inform the <code>JobStore</code> that the scheduler has completed the
     * firing of the given <code>Trigger</code> (and the execution of its
     * associated <code>Job</code> completed, threw an exception, or was vetoed),
     * and that the <code>{@link org.quartz.JobDataMap}</code>
     * in the given <code>JobDetail</code> should be updated if the <code>Job</code>
     * is stateful.
     * @param trigger the trigger which was completed
     * @param jobDetail the job which was completed
     * @param triggerInstCode the status of the completed job
     * @param jedis a thread-safe Redis connection
     */
    @Override
    public void triggeredJobComplete(OperableTrigger trigger, JobDetail jobDetail, Trigger.CompletedExecutionInstruction triggerInstCode, Jedis jedis) throws JobPersistenceException, ClassNotFoundException {
        final String jobHashKey = redisSchema.jobHashKey(jobDetail.getKey());
        final String jobDataMapHashKey = redisSchema.jobDataMapHashKey(jobDetail.getKey());
        final String triggerHashKey = redisSchema.triggerHashKey(trigger.getKey());
        logger.debug(String.format("Job %s completed.", jobHashKey));
        // what is read: does the job and the trigger still exist, the triggers of the job. One request
        Pipeline readPipe = jedis.pipelined();
        final Response<Boolean> jobExists = readPipe.exists(jobHashKey);
        final Response<Boolean> triggerExistsResponse = readPipe.exists(triggerHashKey);
        final Response<Set<String>> jobTriggers = readPipe.smembers(redisSchema.jobTriggersSetKey(jobDetail.getKey()));
        syncChecked(readPipe);
        if(jobExists.get()) {
            // job was not deleted during execution
            final boolean disallowConcurrent = isJobConcurrentExecutionDisallowed(jobDetail.getJobClass());
            // the state of the blocked triggers of the job, in one request
            final Map<String, Response<Double>> blocked = new LinkedHashMap<>();
            final Map<String, Response<Double>> pausedBlocked = new HashMap<>();
            if (disallowConcurrent && !jobTriggers.get().isEmpty()) {
                readPipe = jedis.pipelined();
                for (String triggerOfJob : jobTriggers.get()) {
                    blocked.put(triggerOfJob, readPipe.zscore(redisSchema.triggerStateKey(RedisTriggerState.BLOCKED), triggerOfJob));
                    pausedBlocked.put(triggerOfJob, readPipe.zscore(redisSchema.triggerStateKey(RedisTriggerState.PAUSED_BLOCKED), triggerOfJob));
                }
                syncChecked(readPipe);
            }
            // all changes in one request
            final Pipeline pipe = jedis.pipelined();
            boolean write = false;
            if (isPersistJobDataAfterExecution(jobDetail.getJobClass())) {
                // update the job data map
                JobDataMap jobDataMap = jobDetail.getJobDataMap();
                pipe.del(jobDataMapHashKey);
                if (jobDataMap != null && !jobDataMap.isEmpty()) {
                    pipe.hmset(jobDataMapHashKey, getStringDataMap(jobDataMap));
                }
                write = true;
            }
            if (disallowConcurrent) {
                // unblock the job and its triggers
                pipe.srem(redisSchema.blockedJobsSet(), jobHashKey);
                pipe.del(redisSchema.jobBlockedKey(jobDetail.getKey()));
                for (Map.Entry<String, Response<Double>> blockedTrigger : blocked.entrySet()) {
                    final Double blockedScore = blockedTrigger.getValue().get();
                    if (blockedScore != null) {
                        queueTriggerState(pipe, RedisTriggerState.WAITING, blockedScore, blockedTrigger.getKey(), false, null);
                    } else {
                        final Double pausedScore = pausedBlocked.get(blockedTrigger.getKey()).get();
                        if (pausedScore != null) {
                            queueTriggerState(pipe, RedisTriggerState.PAUSED, pausedScore, blockedTrigger.getKey(), false, null);
                        }
                    }
                }
                write = true;
            }
            if (write) {
                syncChecked(pipe);
            }
            if (disallowConcurrent) {
                signaler.signalSchedulingChange(0L);
            }
        }
        else{
            // unblock the job, even if it has been deleted
            jedis.srem(redisSchema.blockedJobsSet(), jobHashKey);
        }

        if(triggerExistsResponse.get()){
            // trigger was not deleted during job execution
            if(triggerInstCode == Trigger.CompletedExecutionInstruction.DELETE_TRIGGER){
                if(trigger.getNextFireTime() == null){
                    // double-check for possible reschedule within job execution, which would cancel the need to delete.
                    // A trigger still acquired has not had its fire recorded, so the stored next fire time is stale.
                    if(deleteBecauseNoFurtherFire(triggerHashKey, jedis.hget(triggerHashKey, TRIGGER_NEXT_FIRE_TIME), jedis)){
                        removeTrigger(trigger.getKey(), jedis);
                    }
                }
                else{
                    removeTrigger(trigger.getKey(), jedis);
                    signaler.signalSchedulingChange(0L);
                }
            }
            else if(triggerInstCode == Trigger.CompletedExecutionInstruction.SET_TRIGGER_COMPLETE){
                setTriggerState(RedisTriggerState.COMPLETED, (double) System.currentTimeMillis(), triggerHashKey, jedis);
                signaler.signalSchedulingChange(0L);
            }
            else if(triggerInstCode == Trigger.CompletedExecutionInstruction.SET_TRIGGER_ERROR){
                logger.debug(String.format("Trigger %s set to ERROR state.", triggerHashKey));
                final double score = trigger.getNextFireTime() != null ? (double) trigger.getNextFireTime().getTime() : 0;
                setTriggerState(RedisTriggerState.ERROR, score, triggerHashKey, jedis);
                signaler.signalSchedulingChange(0L);
            }
            else if(triggerInstCode == Trigger.CompletedExecutionInstruction.SET_ALL_JOB_TRIGGERS_ERROR){
                final String jobTriggersSetKey = redisSchema.jobTriggersSetKey(jobDetail.getKey());
                for (String errorTriggerHashKey : jedis.smembers(jobTriggersSetKey)) {
                    final String nextFireTime = jedis.hget(errorTriggerHashKey, TRIGGER_NEXT_FIRE_TIME);
                    final double score = isNullOrEmpty(nextFireTime) ? 0 : Double.parseDouble(nextFireTime);
                    setTriggerState(RedisTriggerState.ERROR, score, errorTriggerHashKey, jedis);
                }
                signaler.signalSchedulingChange(0L);
            }
            else if(triggerInstCode == Trigger.CompletedExecutionInstruction.SET_ALL_JOB_TRIGGERS_COMPLETE){
                final String jobTriggerSetKey = redisSchema.jobTriggersSetKey(jobDetail.getKey());
                for (String completedTriggerHashKey : jedis.smembers(jobTriggerSetKey)) {
                    setTriggerState(RedisTriggerState.COMPLETED, (double) System.currentTimeMillis(), completedTriggerHashKey, jedis);
                }
                signaler.signalSchedulingChange(0L);
            }
        }
    }
}
