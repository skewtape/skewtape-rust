//! A list across its pages.
//!
//! A generated call reads one page: its `limit` is that page's size, and the
//! answer's `next_cursor` leads to the next. [`List`] runs a call page after
//! page and hands over the items, as the lists of the Python and TypeScript
//! SDKs do.
//!
//! [`List::limit`] is the most items the list returns. With it, reading
//! stops once that many are in hand, and each request asks for no more than
//! what is left, so a limit of up to 1,000 is one request. Without it the
//! list is every item.
//!
//! [`List::page_size`] is how many items one request asks for, 1 to 1,000.
//! It changes how many requests a list takes, never what it returns.
//! Without it a list with no limit asks for 100 at a time, and a list with a
//! limit asks for what is left, up to 1,000.
//!
//! ```no_run
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let sk = skewtape::Client::new()?;
//! let sk = &sk;
//! let mut markets = skewtape::List::new(|cursor: Option<String>, size| async move {
//!     let page = sk
//!         .send(|api| {
//!             let call = api.list_markets().venue("polymarket").limit(size);
//!             match &cursor {
//!                 Some(c) => call.cursor(c.as_str()),
//!                 None => call,
//!             }
//!             .send()
//!         })
//!         .await?
//!         .into_inner();
//!     Ok::<_, skewtape::Error<skewtape::types::ErrorEnvelope>>((page.data, page.next_cursor.0))
//! })
//! .limit(2)?; // two markets, one request
//! while let Some(market) = markets.next().await {
//!     println!("{}", market?.market_id);
//! }
//! # Ok(())
//! # }
//! ```

use std::{collections::VecDeque, fmt, future::Future, num::NonZeroU64};

/// The largest page the API serves.
pub const MAX_PAGE_SIZE: u64 = 1000;
/// How many items a list with no limit asks for at a time when no page size
/// is given: the API's own default.
pub const DEFAULT_PAGE_SIZE: u64 = 100;

/// An option a [`List`] cannot run with. It comes before any request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ListError {
    /// The limit is 0: it is the most items the list returns, 1 or more.
    Limit,
    /// The page size is not 1 to [`MAX_PAGE_SIZE`].
    PageSize,
}

impl fmt::Display for ListError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ListError::Limit => write!(
                f,
                "skewtape: the limit is the most items the list returns: 1 or more, or none for every item"
            ),
            ListError::PageSize => write!(
                f,
                "skewtape: the page size is how many items one request asks for: 1 to {MAX_PAGE_SIZE}"
            ),
        }
    }
}

impl std::error::Error for ListError {}

/// The items of a paged list, read a page at a time as the one before runs
/// out. Nothing is read until [`List::next`] is awaited.
///
/// `page(cursor, size)` reads one page: at most `size` items from `cursor`
/// (`None` for the first page), and the cursor of the next page, `None` on
/// the last. It is one generated call (see the [module](self)'s example).
pub struct List<T, F> {
    page: F,
    /// How many items are still to return under a limit; None is no limit.
    left: Option<u64>,
    page_size: Option<u64>,
    cursor: Option<String>,
    items: VecDeque<T>,
    /// No page is left to read: the last one came, or a page failed.
    done: bool,
}

impl<T, F> fmt::Debug for List<T, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("List")
            .field("left", &self.left)
            .field("page_size", &self.page_size)
            .field("done", &self.done)
            .finish_non_exhaustive()
    }
}

impl<T, E, F, Fut> List<T, F>
where
    F: FnMut(Option<String>, NonZeroU64) -> Fut,
    Fut: Future<Output = Result<(Vec<T>, Option<String>), E>>,
{
    /// A list read with `page`: every item, 100 a request, until
    /// [`List::limit`] or [`List::page_size`] say otherwise.
    pub fn new(page: F) -> Self {
        List {
            page,
            left: None,
            page_size: None,
            cursor: None,
            items: VecDeque::new(),
            done: false,
        }
    }

    /// The most items the list returns, 1 or more. Reading stops once that
    /// many are in hand, and each request asks for no more than what is
    /// left: up to 1,000 is one request.
    pub fn limit(mut self, limit: u64) -> Result<Self, ListError> {
        if limit == 0 {
            return Err(ListError::Limit);
        }
        self.left = Some(limit);
        Ok(self)
    }

    /// How many items one request asks for, 1 to [`MAX_PAGE_SIZE`]. It
    /// changes the number of requests, never the items.
    pub fn page_size(mut self, page_size: u64) -> Result<Self, ListError> {
        if !(1..=MAX_PAGE_SIZE).contains(&page_size) {
            return Err(ListError::PageSize);
        }
        self.page_size = Some(page_size);
        Ok(self)
    }

    /// How many items the next request asks for.
    fn size(&self) -> NonZeroU64 {
        let size = match self.left {
            None => self.page_size.unwrap_or(DEFAULT_PAGE_SIZE),
            Some(left) => left.min(self.page_size.unwrap_or(MAX_PAGE_SIZE)),
        };
        NonZeroU64::new(size).unwrap_or(NonZeroU64::MIN)
    }

    /// The next item: `None` once the list is over, at its end or at the
    /// limit. A page's error ends the list: it comes once, as `Some(Err)`,
    /// then `None`.
    pub async fn next(&mut self) -> Option<Result<T, E>> {
        loop {
            if self.left == Some(0) {
                return None;
            }
            if let Some(item) = self.items.pop_front() {
                if let Some(left) = self.left.as_mut() {
                    *left -= 1;
                }
                return Some(Ok(item));
            }
            if self.done {
                return None;
            }
            let size = self.size();
            match (self.page)(self.cursor.take(), size).await {
                Ok((items, next)) => {
                    self.items = items.into();
                    match next {
                        Some(cursor) if !cursor.is_empty() => self.cursor = Some(cursor),
                        _ => self.done = true,
                    }
                }
                Err(e) => {
                    self.done = true;
                    return Some(Err(e));
                }
            }
        }
    }

    /// Every item the list has left to return, in one `Vec`, or the first
    /// error.
    pub async fn collect(mut self) -> Result<Vec<T>, E> {
        let mut out = Vec::new();
        while let Some(item) = self.next().await {
            out.push(item?);
        }
        Ok(out)
    }

    /// The first item, or `None` when the list has none: one request, for
    /// one item.
    pub async fn first(mut self) -> Result<Option<T>, E> {
        self.left = Some(1);
        self.next().await.transpose()
    }
}
