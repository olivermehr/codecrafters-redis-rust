use super::{RespError, RespServer};
use crate::format_simple_string;
use crate::{ClientMode, CommandResponse, format_array, format_bulk_string};

impl RespServer {
    pub(crate) async fn ping(&mut self) -> Result<CommandResponse, RespError> {
        if let ClientMode::Subscribe = *self.client_state.lock().unwrap() {
            return Ok(CommandResponse::Single(format_array(&[
                format_bulk_string("pong".to_string()),
                format_bulk_string(String::new()),
            ])));
        }
        Ok(CommandResponse::Single(format_simple_string(String::from(
            "PONG",
        ))))
    }
}
