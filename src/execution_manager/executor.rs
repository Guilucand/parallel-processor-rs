use crate::execution_manager::objects_pool::{PoolObject, PoolObjectTrait};
use crate::execution_manager::packet::{Packet, PacketTrait};
pub use crate::execution_manager::packets_channel::bounded::RecvOr;
use crate::execution_manager::packets_channel::bounded::{
    PacketsChannelReceiverBounded, PacketsChannelSenderBounded, WakeReceivers,
};
use crate::execution_manager::packets_channel::unbounded::PacketsChannelReceiverUnbounded;
use crate::execution_manager::thread_pool::ScopedThreadPool;
use std::sync::{Arc, Barrier, BarrierWaitResult};

pub trait AsyncExecutor: Sized + Send + Sync + 'static {
    type InputPacket: PoolObjectTrait;
    type OutputPacket: PacketTrait;
    type GlobalParams: Send + Sync + 'static;
    type InitData: Send + Sync + 'static;
    const ALLOW_PARALLEL_ADDRESS_EXECUTION: bool;

    fn new() -> Self;

    fn executor_main<'a>(
        &'a mut self,
        global_params: &'a Self::GlobalParams,
        receiver: ExecutorReceiver<Self>,
    );
}

pub struct AddressConsumer<E: AsyncExecutor> {
    pub(crate) init_data: Arc<E::InitData>,
    pub(crate) packets_queue:
        Arc<PoolObject<PacketsChannelReceiverBounded<Packet<E::InputPacket>>>>,
}

impl<E: AsyncExecutor> Clone for AddressConsumer<E> {
    fn clone(&self) -> Self {
        AddressConsumer {
            init_data: self.init_data.clone(),
            packets_queue: self.packets_queue.clone(),
        }
    }
}

pub struct AddressProducer<P: PoolObjectTrait> {
    pub(crate) packets_queue: PacketsChannelSenderBounded<Packet<P>>,
}

impl<P: PoolObjectTrait> AddressProducer<P> {
    pub fn send_packet(&self, packet: Packet<P>) {
        self.packets_queue.send(packet);
    }
}

pub struct ExecutorReceiver<E: AsyncExecutor> {
    pub(crate) addresses_receiver: PacketsChannelReceiverUnbounded<AddressConsumer<E>>,
    pub(crate) thread_pool: Option<Arc<ScopedThreadPool>>,
    pub(crate) barrier: Arc<Barrier>,
}

impl<E: AsyncExecutor> ExecutorReceiver<E> {
    pub fn obtain_address(&mut self) -> Result<ExecutorAddressOperations<E>, ()> {
        // An address allowed to run on multiple threads goes back into the queue, for the other
        // threads, while its packets queue is active. It goes back under the same lock as the pop:
        // with the addresses' senders all dropped, a thread finding the queue empty while the
        // address is being passed on would otherwise stop for good.
        let address_receiver = match self.addresses_receiver.recv_requeue(|address| {
            (E::ALLOW_PARALLEL_ADDRESS_EXECUTION && address.packets_queue.is_active())
                .then(|| address.clone())
        }) {
            Some(value) => value,
            None => return Err(()),
        };

        Ok(ExecutorAddressOperations {
            address_data: address_receiver,
            thread_pool: self.thread_pool.clone(),
        })
    }

    pub fn wait_for_executors(&self) -> BarrierWaitResult {
        self.barrier.wait()
    }
}

pub struct ExecutorAddressOperations<E: AsyncExecutor> {
    address_data: AddressConsumer<E>,
    thread_pool: Option<Arc<ScopedThreadPool>>,
}
/// Wakes the executors waiting for a packet of an address in [`ExecutorAddressOperations::receive_packet_or`],
/// so that they check their wake condition again.
#[derive(Clone)]
pub struct PacketsWaker(Arc<dyn WakeReceivers>);

impl PacketsWaker {
    pub fn wake_all(&self) {
        self.0.wake_receivers();
    }
}

impl<E: AsyncExecutor> ExecutorAddressOperations<E> {
    pub fn receive_packet(&self) -> Option<Packet<E::InputPacket>> {
        self.address_data.packets_queue.recv()
    }

    /// A packet if one is waiting; else [`RecvOr::Woken`] if `woken` holds; else waits for either,
    /// `woken` being checked again whenever a [`PacketsWaker`] of the address wakes the executors.
    /// [`RecvOr::Closed`] once no packet is left and none can come.
    pub fn receive_packet_or(&self, woken: impl FnMut() -> bool) -> RecvOr<Packet<E::InputPacket>> {
        self.address_data.packets_queue.recv_or(woken)
    }

    /// What wakes the executors waiting in [`Self::receive_packet_or`] for this address.
    pub fn packets_waker(&self) -> PacketsWaker {
        PacketsWaker(self.address_data.packets_queue.waker())
    }

    pub fn get_init_data(&self) -> &E::InitData {
        &self.address_data.init_data
    }

    pub fn spawn_executors<'a>(
        &'a self,
        count: usize,
        executor: impl Fn(usize) + Send + Sync + 'a,
    ) {
        if count == 1 {
            executor(0);
        } else {
            self.thread_pool
                .as_ref()
                .unwrap()
                .run_scoped_optional(count, |i| executor(i));
        }
    }
}

impl<E: AsyncExecutor> Drop for ExecutorAddressOperations<E> {
    fn drop(&mut self) {
        // Wait for the senders to terminate while ensuring that no more packets are waiting
        assert!(self.address_data.packets_queue.recv().is_none());
    }
}
