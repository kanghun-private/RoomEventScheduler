using System.Diagnostics;
using System.Collections.Concurrent;
using Microsoft.Extensions.ObjectPool;

namespace RoomEventScheduler;

public class Event
{
    public long delayTick { get; set; } = 0;
    public long ownerID { get; set; } = 0;
    public byte[] message { get; set; }
}

public class EventContainer
{
    public int roomNo { get; set; }
    public List<Event>[] fixList = new List<Event>[Define.SCHEDULE_FIX_SLOT];
    public PriorityQueue<Event, long> flexList = new PriorityQueue<Event, long>();

    private readonly object fixLock = new();
    private readonly object flexLock = new();

    public object GetFixLockObject() => fixLock; // 외부에서 _lock에 접근 가능
    public object GetFlexLockObject() => flexLock; // 외부에서 _lock에 접근 가능

    public EventContainer()
    {
        fixList = Enumerable.Range(0, Define.SCHEDULE_FIX_SLOT).Select(i => new List<Event>()).ToArray();
    }

    public void Clear()
    {
        roomNo = 0;
        flexList.Clear();
        fixList.ToList().ForEach(list => list.Clear());
    }
}
class EventContainerPolicy : PooledObjectPolicy<EventContainer>
{
    // 객체를 새로 생성할 때 호출
    public override EventContainer Create()
    {
        return new EventContainer();
    }

    // 객체를 풀에 반환할 때 호출. 재사용 가능한지 결정
    public override bool Return(EventContainer obj)

    {
        obj.Clear(); // 객체 상태 초기화
        return true; // 객체를 재사용할 수 있으면 true
    }
}

public class Scheduler
{
    public Action<byte[]> distributeFunc;
 
    private Stopwatch stopwatch = Stopwatch.StartNew();
    private DefaultObjectPool<EventContainer> eventContainerPool;
    private ConcurrentDictionary<int, EventContainer> _jobContainers = new ConcurrentDictionary<int, EventContainer>();
    private long fireTick;
    private long nextTick =0; // 다음 실행 예정 시간 (ms)
    private CancellationTokenSource cts = new(); // 개선: 중단 토큰
    private Thread timerThread; // 개선: 타이머 스레드 핸들

    public void Init(int maxEventContainer)
    {
        fireTick =0; 
        eventContainerPool = new DefaultObjectPool<EventContainer>(new EventContainerPolicy(), maximumRetained: maxEventContainer);
    }

    public void Start()
    {
        nextTick = stopwatch.ElapsedMilliseconds + Define.SCHEDULE_INTERVAL; // 첫 실행 시간 설정
        cts = new CancellationTokenSource();
        timerThread = new Thread(() => AccurateTimerLoop(cts.Token))
        {
            IsBackground = true,
            Priority = ThreadPriority.Highest
        };
        timerThread.Start();
    }

    public void Stop()
    {
        cts.Cancel();
        timerThread?.Join();
    }

    private void AccurateTimerLoop(CancellationToken token)
    {
        while (!token.IsCancellationRequested)
        {
            long now = stopwatch.ElapsedMilliseconds; // 현재 경과 시간 (ms)

            if (now >= nextTick) // 다음 실행 시간이 도달했는지 확인
            {
                nextTick += Define.SCHEDULE_INTERVAL; // 다음 실행 예정 시간 증가
                var idx = Interlocked.Increment(ref fireTick);
                idx = (idx % Define.SCHEDULE_FIX_SLOT);
                OnFire(idx);
            }

            Thread.Sleep(1); // CPU 사용률을 낮추면서도 빠른 응답 유지
        }
    }

    public void Destroy()
    {
        _jobContainers.Clear();
        Stop(); // 개선: Stop 호출
    }

    public void Charge(int containerNo, int afterTick, byte[] msg)
    {
        if (afterTick <=0 || msg is null)
        { 
            Debug.WriteLine($"[Scheduler] Invalid afterTick({afterTick}) or msg null"); // 개선: 진단 로그
            return;
        }

        Event bullet = new Event();

        bullet.message = msg;
        bullet.delayTick = afterTick;
        bullet.delayTick += Interlocked.Read(ref fireTick);

        var container = _jobContainers.GetOrAdd(containerNo, _ =>
        {
            var newContainer = eventContainerPool.Get();
            newContainer.roomNo = containerNo;
            return newContainer;
        });

        if (afterTick < Define.SCHEDULE_FIX_SLOT)
        {
            lock (container.GetFixLockObject())
            {
                var idx = (bullet.delayTick % Define.SCHEDULE_FIX_SLOT);
                container.fixList[idx].Add(bullet);
            }
        }
        else
        {
            lock (container.GetFlexLockObject())
            {
                container.flexList.Enqueue(bullet, bullet.delayTick);
            }
        }
    }

    private void OnFire(long idx)
    {
        foreach (var kvp in _jobContainers)
        {
            var container = kvp.Value;
            
            lock (container.GetFixLockObject())
            {
                foreach (Event fixEvt in container.fixList[idx])
                {
                    if (distributeFunc != null)
                        distributeFunc(fixEvt.message);
                }
                container.fixList[idx].Clear();
            }
            
            lock (container.GetFlexLockObject())
            {
                while (container.flexList.Count >0 && fireTick >= container.flexList.Peek().delayTick)
                {
                    var bullet = container.flexList.Dequeue();
                    if (distributeFunc != null)
                        distributeFunc(bullet.message);
                }
            }
        }
    }

    public void RemoveContainer(int containerNo)
    {
        if (_jobContainers.TryRemove(containerNo, out var container))
        {
            eventContainerPool.Return(container);
        }
    }
}