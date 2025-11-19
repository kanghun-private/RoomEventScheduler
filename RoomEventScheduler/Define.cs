using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace RoomEventScheduler
{
    internal class Define
    {
        public const Int32 SCHEDULE_TICK = 1; 
        public const Int32 SCHEDULE_INTERVAL = 100;
        public const Int32 SCHEDULE_FIX_SLOT = (5 * 60 * 1000) / SCHEDULE_INTERVAL; // 5분을 100ms 단위로 나눈 값
    }
}
