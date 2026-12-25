# keeper

Keeps one connection alive that many tasks share, for Foundation packages that speak a protocol of their own: message servers,
databases that send news, chats.

A protocol says what the bytes mean. All the rest is the same everywhere, and `keeper` does it:

- It reads and writes in one task, so jobs of many tasks go out together and never mix.
- It asks the other side whether it is there when it was silent for too long, and gives up when no answer comes.
- It gets a lost connection back, asking less and less often, and keeps the jobs that come in the meantime.
- It stops reading when nobody takes the events, so that the other side slows down, and still says that it is there.
  While somebody waits for an answer it reads on, for that may be the reader.
- It says goodbye when nobody needs the connection any more, and lets the other side end it, so that nothing written last is lost.

The protocol is a struct that implements the contract `Talk`. Its methods never wait: `Read` takes in what has come, `Start`
begins a job, `Event` and `Answer` give what has gathered, and `Resume` goes on with a new connection. So a protocol can be tested
without any connection. `Keep` runs it.

## Use

```
dependency keeper ^0.1.0 registry foundation
dependency octets ^0.1.2 registry foundation
dependency stream ^0.1.3 registry foundation
```

```foundation
import keeper
import octets
import std.concurrent
import std.time
import stream

// Prints what a server says in lines, and never asks anything.
@concurrent.Transferable()
struct listener implements keeper.Talk<bool, String, bool, bool> {
    last Option<String>

    fn Connect(self) Task<Result<keeper.Fresh<bool>, String>> {
        spawn connect()
    }

    fn Resume(&self, $word bool, &out octets.Octets) String {
        "connected again"
    }

    fn Read(
        &self,
        &line stream.Stream,
        room usize,
        &out octets.Octets
    ) Option<String> {
        if self.last.IsSome() return .None
        const end = line.Held.Find(10, line.From) else {
            return .None
        }
        self.last = line.Take(end - line.From).Text()
        line.Skip(1)
        .None
    }

    fn Start(&self, $job bool, &out octets.Octets) void {}

    fn Ask(&self, &out octets.Octets) void {
        out.AddText("PING\n")
    }

    fn Event(&self) Option<String> {
        const out = replace self.last with .None
        out
    }

    fn Answer(&self) Option<keeper.Due<bool>> {
        .None
    }

    fn Written(&self, fault Option<stream.Error>) void {}

    fn Lost(&self, loss keeper.Loss) keeper.Verdict<String> {
        const event = "lost: " + keeper.Reason(loss)
        keeper.Verdict<String> { Event = event IsLast = false }
    }

    fn Leave(&self, &out octets.Octets) void {
        out.AddText("QUIT\n")
    }

    fn Terms(self) keeper.Terms {
        keeper.Terms {
            Silence = time.Seconds(60)
            Patience = time.Seconds(10)
            Room = 1
        }
    }
}

task connect() Result<keeper.Fresh<bool>, String> {
    const dialing = stream.Dial(stream.To("localhost", 7000))
    const dialed = $dialing.wait()
    match dialed {
        Ok(line): .Ok(keeper.Fresh<bool> { Line = line Word = true })
        Err(reason): .Err(stream.Reason(reason))
    }
}

fn main() i32 {
    const connecting = spawn connect()
    const connected = $connecting.wait()
    const fresh = connected else reason {
        print(reason)
        return 1
    }
    const keeper.Fresh { Line Word } = fresh
    const kept = keeper.Keep<listener, bool, String, bool, bool>(
        listener { last = .None },
        $Line,
        octets.New()
    )
    const keeper.Kept { Jobs Events Running } = kept
    const reading = spawn show($Events)
    $reading.wait()
    0
}

task show($events Receiver<String>) void {
    while true {
        const received = events.receive()
        const event = received else {
            return
        }
        print(event)
    }
}
```

## License

MIT OR Apache-2.0.
