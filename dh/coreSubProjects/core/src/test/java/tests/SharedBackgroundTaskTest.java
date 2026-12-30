package tests;

import com.seibel.distanthorizons.core.util.threading.SharedBackgroundTask;
import org.junit.Assert;
import org.junit.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

public class SharedBackgroundTaskTest
{
	private static final String THREAD_PREFIX = "DH-Shared Background ";

	private static long backgroundThreads()
	{
		return Thread.getAllStackTraces().keySet().stream()
			.filter(thread -> thread.isAlive() && thread.getName().startsWith(THREAD_PREFIX)).count();
	}

	private static void await(BooleanSupplier condition) throws Exception
	{
		long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
		while (!condition.getAsBoolean() && System.nanoTime() < deadline)
		{
			Thread.sleep(5);
		}
		Assert.assertTrue("Condition timed out", condition.getAsBoolean());
	}

	private static void awaitLatch(CountDownLatch latch)
	{
		try
		{
			if (!latch.await(10, TimeUnit.SECONDS))
			{
				throw new IllegalStateException("Latch timed out");
			}
		}
		catch (InterruptedException e)
		{
			Thread.currentThread().interrupt();
			throw new IllegalStateException(e);
		}
	}

	@Test
	public void dimensionCountDoesNotIncreaseThreadBound() throws Exception
	{
		for (int levels : new int[] {1, 10, 50, 100})
		{
			List<SharedBackgroundTask> tasks = new ArrayList<>();
			AtomicReference<Exception> error = new AtomicReference<>();
			AtomicInteger[] counts = new AtomicInteger[levels * 5];
			try
			{
				for (int i = 0; i < counts.length; i++)
				{
					AtomicInteger count = new AtomicInteger();
					counts[i] = count;
					tasks.add(SharedBackgroundTask.start(count::incrementAndGet, 1, () -> 5, error::set));
				}
				await(() ->
				{
					for (AtomicInteger count : counts)
					{
						if (count.get() < 3) { return false; }
					}
					return true;
				});
				Assert.assertNull(error.get());
				long threads = backgroundThreads();
				Assert.assertTrue("Timer + workers must stay bounded: " + threads, threads <= 5);
				System.out.println("Shared background benchmark: levels=" + levels
					+ ", registrations=" + counts.length + ", liveThreads=" + threads);
			}
			finally
			{
				tasks.forEach(SharedBackgroundTask::close);
			}
			await(() -> backgroundThreads() == 0);
		}
	}

	@Test
	public void callbackNeverOverlapsAndExceptionsDoNotStopIt() throws Exception
	{
		AtomicInteger concurrent = new AtomicInteger();
		AtomicInteger maxConcurrent = new AtomicInteger();
		AtomicInteger calls = new AtomicInteger();
		AtomicInteger errors = new AtomicInteger();
		try (SharedBackgroundTask task = SharedBackgroundTask.start(() ->
		{
			int current = concurrent.incrementAndGet();
			maxConcurrent.accumulateAndGet(current, Math::max);
			try
			{
				if (calls.incrementAndGet() == 1) { throw new IllegalStateException("Expected test exception"); }
				try { Thread.sleep(15); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
			}
			finally { concurrent.decrementAndGet(); }
		}, 1, () -> 1, error -> errors.incrementAndGet()))
		{
			await(() -> calls.get() >= 5);
			Assert.assertEquals(1, maxConcurrent.get());
			Assert.assertEquals(1, errors.get());
		}
		await(() -> backgroundThreads() == 0);
	}

	@Test
	public void closingOneRegistrationWaitsForItsCallbackAndLeavesOthersRunning() throws Exception
	{
		CountDownLatch entered = new CountDownLatch(1);
		CountDownLatch release = new CountDownLatch(1);
		CountDownLatch closeStarted = new CountDownLatch(1);
		AtomicBoolean closed = new AtomicBoolean();
		AtomicBoolean interruptRestored = new AtomicBoolean();
		AtomicInteger otherCalls = new AtomicInteger();
		AtomicInteger calls = new AtomicInteger();
		SharedBackgroundTask task = SharedBackgroundTask.start(() ->
		{
			calls.incrementAndGet();
			entered.countDown();
			awaitLatch(release);
		}, 1, () -> 1, error -> { throw new AssertionError(error); });
		try (SharedBackgroundTask other = SharedBackgroundTask.start(otherCalls::incrementAndGet, 1, () -> 1,
			error -> { throw new AssertionError(error); }))
		{
			Assert.assertTrue(entered.await(5, TimeUnit.SECONDS));
			Thread closer = new Thread(() ->
			{
				Thread.currentThread().interrupt();
				closeStarted.countDown();
				task.close();
				interruptRestored.set(Thread.currentThread().isInterrupted());
				closed.set(true);
			});
			closer.start();
			Assert.assertTrue(closeStarted.await(5, TimeUnit.SECONDS));
			await(() -> otherCalls.get() >= 5);
			Assert.assertFalse("close must wait until the callback releases its resources", closed.get());
			release.countDown();
			closer.join(5_000);
			Assert.assertFalse(closer.isAlive());
			Assert.assertTrue(interruptRestored.get());
			int otherBefore = otherCalls.get();
			await(() -> otherCalls.get() > otherBefore);
			Assert.assertEquals(1, calls.get());
			task.close(); // idempotent
		}
		finally
		{
			release.countDown();
			task.close();
		}
		await(() -> backgroundThreads() == 0);
	}

	@Test
	public void saturationRetriesWithoutLosingTasksAndQueuedClosePreventsExecution() throws Exception
	{
		List<SharedBackgroundTask> blockers = new ArrayList<>();
		List<SharedBackgroundTask> pending = new ArrayList<>();
		CountDownLatch entered = new CountDownLatch(4);
		CountDownLatch release = new CountDownLatch(1);
		AtomicReference<Exception> error = new AtomicReference<>();
		AtomicInteger canceledCalls = new AtomicInteger();
		SharedBackgroundTask canceled = null;
		try
		{
			for (int i = 0; i < 4; i++)
			{
				blockers.add(SharedBackgroundTask.start(() ->
				{
					entered.countDown();
					awaitLatch(release);
				}, 1, () -> 60_000, error::set));
			}
			Assert.assertTrue(entered.await(5, TimeUnit.SECONDS));
			canceled = SharedBackgroundTask.start(canceledCalls::incrementAndGet, 1, () -> 1, error::set);
			CountDownLatch allRan = new CountDownLatch(400); // exceeds the bounded worker queue
			for (int i = 0; i < 400; i++)
			{
				pending.add(SharedBackgroundTask.start(allRan::countDown, 1, () -> 60_000, error::set));
			}
			Thread.sleep(200); // Let the timer encounter a full worker queue.
			canceled.close();
			Assert.assertTrue(backgroundThreads() <= 5);
			release.countDown();
			Assert.assertTrue("Rejected tasks must eventually retry", allRan.await(10, TimeUnit.SECONDS));
			Assert.assertEquals(0, canceledCalls.get());
			Assert.assertNull(error.get());
		}
		finally
		{
			release.countDown();
			if (canceled != null) { canceled.close(); }
			blockers.forEach(SharedBackgroundTask::close);
			pending.forEach(SharedBackgroundTask::close);
		}
		await(() -> backgroundThreads() == 0);
	}

	@Test
	public void drainBeforeDatabaseClosePersistsUpdates() throws Exception
	{
		Path database = Files.createTempFile("dh-background-task-", ".sqlite");
		AtomicReference<Exception> error = new AtomicReference<>();
		try
		{
			try (Connection connection = DriverManager.getConnection("jdbc:sqlite:" + database))
			{
				try (Statement statement = connection.createStatement())
				{
					statement.execute("CREATE TABLE updates (value INTEGER)");
				}
				AtomicInteger writes = new AtomicInteger();
				SharedBackgroundTask task = SharedBackgroundTask.start(() ->
				{
					try (Statement statement = connection.createStatement())
					{
						statement.executeUpdate("INSERT INTO updates VALUES (1)");
						writes.incrementAndGet();
					}
					catch (Exception e) { throw new IllegalStateException(e); }
				}, 1, () -> 1, error::set);
				try { await(() -> writes.get() >= 5); }
				finally { task.close(); }
				int finalWrites = writes.get();
				// Closing the owner resource is safe after the callback registration drains.
				connection.close();
				Thread.sleep(30);
				Assert.assertEquals(finalWrites, writes.get());
				try (Connection reopened = DriverManager.getConnection("jdbc:sqlite:" + database);
					Statement statement = reopened.createStatement();
					ResultSet rows = statement.executeQuery("SELECT COUNT(*) FROM updates"))
				{
					Assert.assertTrue(rows.next());
					Assert.assertEquals(finalWrites, rows.getInt(1));
				}
				Assert.assertNull(error.get());
			}
		}
		finally { Files.deleteIfExists(database); }
		await(() -> backgroundThreads() == 0);
	}

	@Test
	public void restartAfterLastRegistrationCloses() throws Exception
	{
		for (int i = 0; i < 5; i++)
		{
			CountDownLatch ran = new CountDownLatch(1);
			try (SharedBackgroundTask task = SharedBackgroundTask.start(ran::countDown, 1, () -> 1,
				error -> { throw new AssertionError(error); }))
			{
				Assert.assertTrue(ran.await(5, TimeUnit.SECONDS));
			}
			await(() -> backgroundThreads() == 0);
		}
	}
}
