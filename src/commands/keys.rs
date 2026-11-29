use crate::{CommandResponse, commands::CommandFnArgs, format_bulk_string};
use std::collections::HashSet;

use crate::{
    RespServer, Storage, StorageType, format_array, format_error_string, format_integer_string,
    format_simple_string, get_bulk_string_arg, resp::error::RespError,
};

impl RespServer {
    pub async fn keys(
        &mut self,
        CommandFnArgs {
            mut args,
            cmd_string,
        }: CommandFnArgs,
    ) -> Result<CommandResponse, RespError> {
        let pattern = get_bulk_string_arg(args.next())?;
        if pattern.eq_ignore_ascii_case("*") {
            return Ok(CommandResponse::Single(format_array(
                &self
                    .storage
                    .lock()
                    .unwrap()
                    .keys()
                    .cloned()
                    .map(format_bulk_string)
                    .collect::<Vec<String>>(),
            )));
        }
        panic!("unrecognised pattern")
    }
}
