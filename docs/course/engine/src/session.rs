
/// One client's session with one worker, run to completion on each call. The server's own loop does
/// the same work, but parks its thread between commands. A page has no thread to park.
pub struct Session {
    worker: Worker,
    server: Server,
    tails: HashMap<TailKey, Tail>,
    catalog: Catalog,
    parser: crate::cmd::LineParser,
    sender: Sender<Out>,
    replies: Receiver<Out>,
}

impl Session {
    pub fn new() -> Self {
        // The program with its walkthroughs is larger than the server's default limit.
        std::env::set_var("DDIR_MAX_PROGRAM_BYTES", (4 << 20).to_string());
        let allocator = timely::communication::Allocator::Thread(Default::default());
        let worker = Worker::new(Default::default(), allocator, Some(std::time::Instant::now()));
        let catalog = Catalog::default();
        let (sender, replies) = std::sync::mpsc::channel();
        let mut server = Server::new();
        server.set_passes(passes_from_env().expect("the default passes parse"));
        let parser = crate::cmd::LineParser::new(catalog.clone());
        Session { worker, server, tails: HashMap::new(), catalog, parser, sender, replies }
    }

    /// Run every command in the text and return everything the server wrote, in wire order.
    pub fn send(&mut self, text: &str) -> Vec<u8> {
        for line in text.lines() {
            let Some((reqid, command)) = self.parser.feed(line) else { continue };
            let command = command.and_then(crate::cmd::prepare);
            // Admission records the shapes that later feeds are parsed at.
            let (events, admitted) = std::sync::mpsc::channel();
            let request = Request { reqid, kind: command, resp: self.sender.clone(), connection_id: 0 };
            let _ = self.catalog.enqueue(ControlEvent::Request(request), &events);
            let Ok(ControlEvent::Request(request)) = admitted.recv() else { continue };
            self.run(request);
            self.server.follow_physical();
            while self.busy() {
                self.worker.step();
            }
        }
        self.replies.try_iter().flat_map(Out::into_wire).collect()
    }

    /// Whether an operator is ready to run. The server parks its thread when none is.
    fn busy(&self) -> bool {
        self.worker.activations().borrow().empty_for() == Some(std::time::Duration::ZERO)
    }

    fn run(&mut self, request: Request) {
        let Request { reqid, kind, resp, connection_id } = request;
        let mut shutdown = false;
        let (server, tails, worker) = (&mut self.server, &mut self.tails, &mut self.worker);
        if let Ok(PreparedCommand::Group(members)) = kind {
            let members = members.into_iter().map(|command| (command, None)).collect();
            let result = execute_group(members, connection_id, &reqid, server, tails, worker, &mut shutdown);
            answer(Some(&resp), &reqid, result);
        } else {
            let catalog = Some(&self.catalog);
            dispatch(kind, connection_id, &reqid, Some(resp), catalog, server, tails, worker, &mut shutdown, None);
        }
    }
}
