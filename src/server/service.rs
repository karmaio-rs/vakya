//! The service contract between HTTP server connections and applications.
use super::RequestContext;
use crate::{
    Request, Response,
    body::{Body, Incoming},
    service::Service,
};
use std::rc::Rc;

/// An asynchronous HTTP handler driven by a server connection.
///
/// Each request comes with its [`RequestContext`]. The context is separate
/// from the request because it is local to the connection's thread and has a
/// single owner, so it cannot travel in [`http::Extensions`], which require
/// `Clone + Send + Sync`.
///
/// Calls on one connection may overlap when its protocol multiplexes requests.
/// HTTP/1 calls the service for one request at a time, but do not rely on it:
/// coordinate mutable shared state as [`Service`] describes.
///
/// A service may respond without reading the request body. If the body has not
/// arrived in full by then, the connection closes after the response. It first
/// discards input until the peer closes, for up to one second, so that a peer
/// that is still sending receives the response.
///
/// Every [`Service`] over `Request<Incoming>` that returns a `Response` is an
/// `HttpService`; it drops the context before the call. Use [`with_context`]
/// for handlers that send informational responses, close the connection, or
/// claim an upgrade. An `Rc` of a type that implements this trait itself is not
/// an `HttpService`; to share such an `app` between connections, serve
/// `with_context(async |request, context| app.call(request, context).await)`.
/// Neither the service nor its future requires `Send`,
/// `Sync`, `Clone`, or `'static`.
#[allow(async_fn_in_trait)]
pub trait HttpService {
    /// The body of responses produced by this service.
    type ResBody: Body;
    /// The error returned by this service.
    type Error;

    /// Handles a request, borrowing the service until the call completes.
    ///
    /// Dropping this future cancels the call. The connection reports a
    /// returned error as a service failure and does not reuse the transport.
    async fn call(
        &self,
        request: Request<Incoming>,
        context: RequestContext,
    ) -> Result<Response<Self::ResBody>, Self::Error>;
}

impl<S, B> HttpService for S
where
    S: Service<Request<Incoming>, Response = Response<B>>,
    B: Body,
{
    type ResBody = B;
    type Error = S::Error;

    #[inline]
    fn call(
        &self,
        request: Request<Incoming>,
        context: RequestContext,
    ) -> impl Future<Output = Result<Response<B>, S::Error>> {
        drop(context);
        Service::call(self, request)
    }
}

/// Wrap an async function that also receives the [`RequestContext`].
///
/// The wrapper retains the concrete future, adds no allocation, and supports
/// closures borrowing local state. The bound lets closure parameters be
/// inferred, so they need no annotations.
///
/// ```
/// use std::convert::Infallible;
/// use vakya::{Request, Response, body::{Empty, Incoming}, server::{HttpService, with_context}};
///
/// async fn example(request: Request<Incoming>, context: vakya::server::RequestContext) {
///     let service = with_context(async |_request, context| {
///         context.close_connection();
///         Ok::<_, Infallible>(Response::new(Empty::new()))
///     });
///     assert!(service.call(request, context).await.is_ok());
/// }
/// ```
#[inline]
pub fn with_context<F, B, E>(function: F) -> WithContext<F>
where
    F: AsyncFn(Request<Incoming>, RequestContext) -> Result<Response<B>, E>,
    B: Body,
{
    WithContext { function }
}

/// A context-aware HTTP service created by [`with_context`].
#[derive(Clone, Copy, Debug)]
pub struct WithContext<F> {
    function: F,
}

impl<F, B, E> HttpService for WithContext<F>
where
    F: AsyncFn(Request<Incoming>, RequestContext) -> Result<Response<B>, E>,
    B: Body,
{
    type ResBody = B;
    type Error = E;

    #[inline]
    fn call(
        &self,
        request: Request<Incoming>,
        context: RequestContext,
    ) -> impl Future<Output = Result<Response<B>, E>> {
        (self.function)(request, context)
    }
}

/// Implements [`HttpService`] for a shared handle to a [`WithContext`].
///
/// A blanket implementation over every handle type would overlap the one for
/// [`Service`], so each handle is listed here.
macro_rules! forward_with_context {
    ($($handle:ty),*) => {
        $(
            impl<F, B, E> HttpService for $handle
            where
                F: AsyncFn(Request<Incoming>, RequestContext) -> Result<Response<B>, E>,
                B: Body,
            {
                type ResBody = B;
                type Error = E;

                #[inline]
                fn call(
                    &self,
                    request: Request<Incoming>,
                    context: RequestContext,
                ) -> impl Future<Output = Result<Response<B>, E>> {
                    (self.function)(request, context)
                }
            }
        )*
    };
}

forward_with_context!(&WithContext<F>, Box<WithContext<F>>, Rc<WithContext<F>>);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        body::{Body, Frame, SizeHint, TrailerHint},
        service::service_fn,
    };
    use bytes::Bytes;
    use std::{
        cell::Cell,
        convert::Infallible,
        future::Future,
        pin::pin,
        task::{Context, Poll, Waker},
    };

    #[test]
    fn plain_services_borrow_local_state_and_preserve_body_ownership() {
        karmaio::Runtime::new().unwrap().block_on(async {
            let calls = Rc::new(Cell::new(0));
            let service = service_fn(async |request: Request<Incoming>| {
                calls.set(calls.get() + 1);
                Ok::<_, Infallible>(Response::new(request.into_body()))
            });
            let (mut producer, incoming) = Incoming::channel(SizeHint::with_exact(1), TrailerHint::None);
            let (context, _receiver, _upgrade) = super::super::context::channel();
            let mut incoming = HttpService::call(&service, Request::new(incoming), context)
                .await
                .unwrap()
                .into_body();
            assert_eq!(calls.get(), 1);
            assert!(!producer.is_abandoned());
            let bytes = Bytes::from_static(b"x");
            let address = bytes.as_ptr();
            let mut offer = pin!(producer.offer(Frame::data(bytes)));
            assert!(
                offer
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            let frame = incoming.next_frame().await.unwrap().unwrap();
            assert_eq!(frame.data_ref().unwrap().as_ref().as_ptr(), address);
            assert!(matches!(
                offer.as_mut().poll(&mut Context::from_waker(Waker::noop())),
                Poll::Ready(Ok(()))
            ));
        });
    }

    #[test]
    fn test_shared_handles_to_context_aware_services_are_http_services() {
        fn assert_http_service<S: HttpService>(_: &S) {}
        let service = with_context(async |_request, _context| Ok::<_, Infallible>(Response::new(crate::body::Empty)));
        assert_http_service(&&service);
        assert_http_service(&Box::new(service));
        assert_http_service(&Rc::new(with_context(async |_request, _context| {
            Ok::<_, Infallible>(Response::new(crate::body::Empty))
        })));
    }

    #[test]
    fn context_aware_services_receive_the_request_context() {
        karmaio::Runtime::new().unwrap().block_on(async {
            let reason = String::from("local failure");
            let service = with_context(async |_request, context| {
                context.close_connection();
                Err::<Response<crate::body::Empty>, _>(reason.as_str())
            });
            let (_producer, incoming) = Incoming::channel(SizeHint::with_exact(0), TrailerHint::None);
            let (context, receiver, _upgrade) = super::super::context::channel();
            let result = service.call(Request::new(incoming), context).await;
            assert_eq!(result.unwrap_err(), "local failure");
            assert!(receiver.close_flag().get());
        });
    }
}
