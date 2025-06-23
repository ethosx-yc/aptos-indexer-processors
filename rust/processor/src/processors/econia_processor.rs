use super::{DefaultProcessingResult, ProcessingResult, ProcessorTrait};
use crate::{
    db::common::models::events_models::events::EventModel,
    utils::{database::DbPool, util::parse_timestamp},
};
use anyhow::anyhow;
use aptos_protos::transaction::v1::{transaction::TxnData, write_set_change::Change, Transaction};
use async_trait::async_trait;
use bigdecimal::BigDecimal;
use chrono::{DateTime, Utc};
use diesel::{result::Error, QueryResult};
use diesel_async::scoped_futures::ScopedFutureExt;
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use econia_db::{
    models::{
        BalanceUpdate, CancelOrderEvent, ChangeOrderSizeEvent, CollateralTypeRegisteredEvent,
        CreatorRewardWithdrawalEvent, DepositEvent, FeesChargedEvent, FillEvent, HoldbackWithdrawalToProtocolEvent,
        MarketAccountHandle, MarketRegistrationEvent, MergeEvent, MetadataUpdateEvent, PlaceLimitOrderEvent,
        PlaceMarketOrderEvent, PlaceSwapOrderEvent, ProtocolFeesWithdrawalEvent, QuestionCreatedEvent,
        QuestionCreationEvent, QuestionCreatorBanStatusChangeEvent, QuestionCreatorCreditsEvent,
        QuestionCreatorWhitelistEvent, QuestionHoldbackParamsUpdateEvent, QuestionHoldbackReleaseEvent,
        QuestionMakerVolumeDiscountParamsUpdateEvent, QuestionProfitDiscountParamsUpdateEvent,
        QuestionProtocolFeeParamsUpdateEvent, QuestionCreatorFeeParamsUpdateEvent, QuestionSettlementResetEvent,
        QuestionTakerFeesWithdrawnEvent, RecognizedMarketEvent, RedemptionEvent, SettlementBufferTimeIncreasedEvent,
        SettlementEvent, SplitEvent, TakerFeeWithdrawalEvent, TakerFillEvent, WithdrawEvent,
    },
    schema::public::{
        balance_updates_by_handle, cancel_order_events, change_order_size_events, collateral_type_registered_events,
        creator_reward_withdrawal_events, deposit_events, fees_charged_events, fill_events, holdback_withdrawal_to_protocol_events,
        market_account_handles, market_registration_events, merge_events, metadata_update_events,
        place_limit_order_events, place_market_order_events, place_swap_order_events, protocol_fees_withdrawal_events,
        question_created_events, question_creation_events, question_creator_ban_status_change_events, question_creator_credits_events,
        question_creator_whitelist_events, question_holdback_params_update_events, question_holdback_release_events,
        question_maker_volume_discount_params_update_events, question_profit_discount_params_update_events,
        question_protocol_fee_params_update_events, question_creator_fee_params_update_events, question_settlement_reset_events,
        question_taker_fees_withdrawn_events, recognized_market_events, redemption_events, settlement_buffer_time_increased_events,
        settlement_events, split_events, taker_fee_withdrawal_events, taker_fill_events, withdraw_events,
    },
};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::HashMap, fmt::Debug, str::FromStr, sync::Arc};

pub const NAME: &str = "econia_processor";

pub const MAX_EVENTS_PER_CHUNCK: usize = 1000;

pub const MAX_TRANSACTION_RETRIES: usize = 10;

pub fn strip_hex_number(hex: String) -> anyhow::Result<String> {
    let (start, end) = hex.split_at(2);

    if start != "0x" {
        Err(anyhow!("Invalid hex provided ({}).", hex))
    } else {
        let r = format!("0x{}", end.trim_start_matches("0"));
        if r == "0x" {
            Ok(String::from("0x0"))
        } else {
            Ok(r)
        }
    }
}

/// Strips type parameters from an event type string.
/// For example: "0x123::module::Event<0x234::other::Type>" becomes "0x123::module::Event"
fn strip_type_parameters(event_type: &str) -> String {
    if let Some(angle_bracket_pos) = event_type.find('<') {
        event_type[..angle_bracket_pos].to_string()
    } else {
        event_type.to_string()
    }
}

/// Checks if an event type matches a base type (ignoring type parameters).
/// For example: "0x123::module::Event<0x234::other::Type>" matches "0x123::module::Event"
fn event_type_matches_base(event_type: &str, base_type: &str) -> bool {
    let stripped_event = strip_type_parameters(event_type);
    stripped_event == base_type
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EconiaProcessorConfig {
    pub econia_address: String,
    pub prediction_market_address: String,
    pub prediction_market_deployer_address: String,
    pub underwriter_id: BigDecimal,
    pub custodian_id: BigDecimal,
}

pub struct EconiaTransactionProcessor {
    connection_pool: Arc<DbPool>,
    config: EconiaProcessorConfig,
}

impl EconiaTransactionProcessor {
    pub fn new(connection_pool: Arc<DbPool>, config: EconiaProcessorConfig) -> Self {
        Self {
            connection_pool,
            config,
        }
    }
}

impl Debug for EconiaTransactionProcessor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = &self.connection_pool.state();
        write!(
            f,
            "DefaultTransactionProcessor {{ connections: {:?}  idle_connections: {:?} }}",
            state.connections, state.idle_connections
        )
    }
}

const HI_64: u128 = 0xffffffffffffffff;
const SHIFT_MARKET_ID: u8 = 64;

fn hex_to_string(hex: &str) -> anyhow::Result<String> {
    if !hex.starts_with("0x") {
        return Err(anyhow!("Hex string is not 0x-prefixed"));
    }

    let mut hex_no_prefix = hex[2..].to_owned();
    // If an odd number of characters, prepend a 0 so that bytes can be decoded.
    if hex_no_prefix.len() % 2 != 0 {
        hex_no_prefix = format!("0{}", hex_no_prefix);
    }
    let hex_bytes =
        hex::decode(hex_no_prefix).map_err(|e| anyhow!("Failed to decode hex: {}", e))?;

    String::from_utf8(hex_bytes)
        .map_err(|e| anyhow!("Failed to convert hex bytes to utf-8 string: {}", e))
}

fn opt_value_to_bool(value: Option<&Value>) -> anyhow::Result<bool> {
    match value {
        Some(Value::Bool(b)) => Ok(b.clone()),
        _ => Err(anyhow!("key not found or not a supported type")),
    }
}

fn opt_value_to_big_decimal(value: Option<&Value>) -> anyhow::Result<BigDecimal> {
    match value {
        Some(Value::String(s)) => Ok(BigDecimal::from_str(s)?),
        Some(Value::Number(n)) if n.is_u64() => Ok(BigDecimal::from(n.as_u64().unwrap())),
        _ => Err(anyhow!(
            "key not found or not a supported number type (i.e float)"
        )),
    }
}

fn opt_value_to_string(value: Option<&Value>) -> anyhow::Result<String> {
    match value {
        Some(Value::String(s)) => Ok(s.clone()),
        _ => Err(anyhow!("key not found or not a supported type")),
    }
}

fn opt_value_to_i16(value: Option<&Value>) -> anyhow::Result<i16> {
    match value {
        Some(Value::String(s)) => Ok(s.parse()?),
        Some(Value::Number(n)) => {
            if n.is_u64() {
                Ok(n.as_u64().unwrap().try_into()?)
            } else if n.is_i64() {
                Ok(n.as_i64().unwrap().try_into()?)
            } else {
                Err(anyhow!(
                    "key not found or not a supported number type (i.e float)"
                ))
            }
        },
        _ => Err(anyhow!(
            "key not found or not a supported number type (i.e float)"
        )),
    }
}

// If we try to insert an event twice, as according to its transaction
// version and event index, the second insertion will just be dropped
// and lost to the wind. It will not return an error.

async fn insert_balance_updates(
    conn: &mut AsyncPgConnection,
    handles: Vec<BalanceUpdate>,
) -> QueryResult<()> {
    let chunks = handles.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(balance_updates_by_handle::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_cancel_order_events(
    conn: &mut AsyncPgConnection,
    events: Vec<CancelOrderEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(cancel_order_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_change_order_size_events(
    conn: &mut AsyncPgConnection,
    events: Vec<ChangeOrderSizeEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(change_order_size_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_fill_events(
    conn: &mut AsyncPgConnection,
    events: Vec<FillEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(fill_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_market_account_handles(
    conn: &mut AsyncPgConnection,
    handles: Vec<MarketAccountHandle>,
) -> Result<(), diesel::result::Error> {
    let chunks = handles.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(market_account_handles::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_recognized_market_events(
    conn: &mut AsyncPgConnection,
    events: Vec<RecognizedMarketEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(recognized_market_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_market_registration_events(
    conn: &mut AsyncPgConnection,
    events: Vec<MarketRegistrationEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(market_registration_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_place_limit_order_events(
    conn: &mut AsyncPgConnection,
    events: Vec<PlaceLimitOrderEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(place_limit_order_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_place_market_order_events(
    conn: &mut AsyncPgConnection,
    events: Vec<PlaceMarketOrderEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(place_market_order_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_place_swap_order_events(
    conn: &mut AsyncPgConnection,
    events: Vec<PlaceSwapOrderEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(place_swap_order_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_taker_fill_events(
    conn: &mut AsyncPgConnection,
    events: Vec<TakerFillEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    let total_chunks = chunks.len();
    for (chunk_index, chunk) in chunks.enumerate() {
        match diesel::insert_into(taker_fill_events::table)
            .values(chunk)
            .on_conflict_do_nothing()
            .execute(conn)
            .await
        {
            Ok(inserted_count) => {
                tracing::debug!(
                    "Successfully inserted {} taker fill events in chunk {}/{}",
                    inserted_count,
                    chunk_index + 1,
                    total_chunks
                );
            },
            Err(e) => {
                tracing::error!(
                    "Failed to insert taker fill events in chunk {}/{}: {:?}",
                    chunk_index + 1,
                    total_chunks,
                    e
                );

                // Log additional context about the chunk that failed
                tracing::error!(
                    "Failed chunk details: chunk_size={}, chunk_index={}",
                    chunk.len(),
                    chunk_index
                );

                // Log sample events from the failed chunk for debugging
                for (i, event) in chunk.iter().take(3).enumerate() {
                    tracing::error!(
                        "Sample event {} from failed chunk: txn_version={}, event_idx={}, user={}, question_id={}, size={}, market_order_id={}, base_traded={}, quote_traded={}, fees={}",
                        i + 1,
                        event.txn_version,
                        event.event_idx,
                        event.user,
                        event.question_id,
                        event.size,
                        event.market_order_id,
                        event.base_traded,
                        event.quote_traded,
                        event.fees
                    );
                }

                return Err(e);
            },
        }
    }

    tracing::info!(
        "Successfully completed insert_taker_fill_events for {} events",
        events.len()
    );
    Ok(())
}

async fn insert_split_events(
    conn: &mut AsyncPgConnection,
    events: Vec<SplitEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(split_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_merge_events(
    conn: &mut AsyncPgConnection,
    events: Vec<MergeEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(merge_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_settlement_events(
    conn: &mut AsyncPgConnection,
    events: Vec<SettlementEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(settlement_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_question_creation_events(
    conn: &mut AsyncPgConnection,
    events: Vec<QuestionCreationEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(question_creation_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_metadata_update_events(
    conn: &mut AsyncPgConnection,
    events: Vec<MetadataUpdateEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(metadata_update_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_question_creator_whitelist_events(
    conn: &mut AsyncPgConnection,
    events: Vec<QuestionCreatorWhitelistEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(question_creator_whitelist_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_question_settlement_reset_events(
    conn: &mut AsyncPgConnection,
    events: Vec<QuestionSettlementResetEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(question_settlement_reset_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_settlement_buffer_time_increased_events(
    conn: &mut AsyncPgConnection,
    events: Vec<SettlementBufferTimeIncreasedEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(settlement_buffer_time_increased_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_collateral_type_registered_events(
    conn: &mut AsyncPgConnection,
    events: Vec<CollateralTypeRegisteredEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(collateral_type_registered_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_question_created_events(
    conn: &mut AsyncPgConnection,
    events: Vec<QuestionCreatedEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(question_created_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_deposit_events(
    conn: &mut AsyncPgConnection,
    events: Vec<DepositEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(deposit_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_withdraw_events(
    conn: &mut AsyncPgConnection,
    events: Vec<WithdrawEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(withdraw_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_redemption_events(
    conn: &mut AsyncPgConnection,
    events: Vec<RedemptionEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(redemption_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_taker_fee_withdrawal_events(
    conn: &mut AsyncPgConnection,
    events: Vec<TakerFeeWithdrawalEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(taker_fee_withdrawal_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_question_creator_credits_events(
    conn: &mut AsyncPgConnection,
    events: Vec<QuestionCreatorCreditsEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(question_creator_credits_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_question_creator_ban_status_change_events(
    conn: &mut AsyncPgConnection,
    events: Vec<QuestionCreatorBanStatusChangeEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(question_creator_ban_status_change_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_question_holdback_params_update_events(
    conn: &mut AsyncPgConnection,
    events: Vec<QuestionHoldbackParamsUpdateEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(question_holdback_params_update_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_question_taker_fees_withdrawn_events(
    conn: &mut AsyncPgConnection,
    events: Vec<QuestionTakerFeesWithdrawnEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(question_taker_fees_withdrawn_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_question_holdback_release_events(
    conn: &mut AsyncPgConnection,
    events: Vec<QuestionHoldbackReleaseEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(question_holdback_release_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_question_protocol_fee_params_update_events(
    conn: &mut AsyncPgConnection,
    events: Vec<QuestionProtocolFeeParamsUpdateEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(question_protocol_fee_params_update_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_question_creator_fee_params_update_events(
    conn: &mut AsyncPgConnection,
    events: Vec<QuestionCreatorFeeParamsUpdateEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(question_creator_fee_params_update_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_question_profit_discount_params_update_events(
    conn: &mut AsyncPgConnection,
    events: Vec<QuestionProfitDiscountParamsUpdateEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(question_profit_discount_params_update_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_question_maker_volume_discount_params_update_events(
    conn: &mut AsyncPgConnection,
    events: Vec<QuestionMakerVolumeDiscountParamsUpdateEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(question_maker_volume_discount_params_update_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_fees_charged_events(
    conn: &mut AsyncPgConnection,
    events: Vec<FeesChargedEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(fees_charged_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_creator_reward_withdrawal_events(
    conn: &mut AsyncPgConnection,
    events: Vec<CreatorRewardWithdrawalEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(creator_reward_withdrawal_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_protocol_fees_withdrawal_events(
    conn: &mut AsyncPgConnection,
    events: Vec<ProtocolFeesWithdrawalEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(protocol_fees_withdrawal_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_holdback_withdrawal_to_protocol_events(
    conn: &mut AsyncPgConnection,
    events: Vec<HoldbackWithdrawalToProtocolEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(holdback_withdrawal_to_protocol_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

fn event_data_to_cancel_order_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    custodian_id: BigDecimal,
) -> anyhow::Result<CancelOrderEvent> {
    let market_id = opt_value_to_big_decimal(event.data.get("market_id"))?;
    let user = strip_hex_number(opt_value_to_string(event.data.get("user"))?)?;
    let order_id = opt_value_to_big_decimal(event.data.get("order_id"))?;
    let reason = opt_value_to_i16(event.data.get("reason"))?;

    let cancel_order_event = CancelOrderEvent {
        txn_version,
        event_idx,
        time,
        user,
        custodian_id,
        order_id,
        market_id,
        reason,
    };

    Ok(cancel_order_event)
}

fn event_data_to_change_order_size_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    custodian_id: BigDecimal,
) -> anyhow::Result<ChangeOrderSizeEvent> {
    let market_id = opt_value_to_big_decimal(event.data.get("market_id"))?;
    let user = strip_hex_number(opt_value_to_string(event.data.get("user"))?)?;
    let order_id = opt_value_to_big_decimal(event.data.get("order_id"))?;
    let side = opt_value_to_bool(event.data.get("side"))?;
    let new_size = opt_value_to_big_decimal(event.data.get("new_size"))?;

    let change_order_size_event = ChangeOrderSizeEvent {
        txn_version,
        event_idx,
        time,
        user,
        custodian_id,
        order_id,
        market_id,
        side,
        new_size,
    };

    Ok(change_order_size_event)
}

fn event_data_to_fill_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    custodian_id: BigDecimal,
) -> anyhow::Result<FillEvent> {
    let emit_address = strip_hex_number(event.account_address.to_string())?;
    let maker_address = strip_hex_number(opt_value_to_string(event.data.get("maker"))?)?;
    let maker_order_id = opt_value_to_big_decimal(event.data.get("maker_order_id"))?;
    let maker_side = opt_value_to_bool(event.data.get("maker_side"))?;
    let market_id = opt_value_to_big_decimal(event.data.get("market_id"))?;
    let price = opt_value_to_big_decimal(event.data.get("price"))?;
    let sequence_number_for_trade =
        opt_value_to_big_decimal(event.data.get("sequence_number_for_trade"))?;
    let size = opt_value_to_big_decimal(event.data.get("size"))?;
    let taker_address = strip_hex_number(opt_value_to_string(event.data.get("taker"))?)?;
    let taker_order_id = opt_value_to_big_decimal(event.data.get("taker_order_id"))?;
    let taker_quote_fees_paid = opt_value_to_big_decimal(event.data.get("taker_quote_fees_paid"))?;

    let fill_event = FillEvent {
        txn_version,
        event_idx,
        emit_address,
        time,
        maker_address,
        maker_custodian_id: custodian_id.clone(),
        maker_order_id,
        maker_side,
        market_id,
        price,
        sequence_number_for_trade,
        size,
        taker_address,
        taker_custodian_id: custodian_id,
        taker_order_id,
        taker_quote_fees_paid,
    };

    Ok(fill_event)
}

fn event_data_to_recognized_market_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    underwriter_id: BigDecimal,
) -> anyhow::Result<RecognizedMarketEvent> {
    let market_info = event
        .data
        .get("recognized_market_info")
        .unwrap()
        .get("vec")
        .unwrap()
        .as_array()
        .unwrap()
        .get(0);
    let mut lot_size = None;
    let mut market_id = None;
    let mut min_size = None;
    let mut tick_size = None;
    match market_info {
        Some(info) => {
            lot_size = Some(opt_value_to_big_decimal(info.get("lot_size"))?);
            market_id = Some(opt_value_to_big_decimal(info.get("market_id"))?);
            min_size = Some(opt_value_to_big_decimal(info.get("min_size"))?);
            tick_size = Some(opt_value_to_big_decimal(info.get("tick_size"))?);
        },
        _ => {},
    }
    let type_data = event.data.get("trading_pair").unwrap();
    let (base_name_generic, base_account_address, base_module_name_hex, base_struct_name_hex) =
        if opt_value_to_string(type_data.get("base_name_generic"))?.is_empty() {
            if let Some(base_type) = type_data.get("base_type") {
                (
                    None,
                    Some(strip_hex_number(opt_value_to_string(
                        base_type.get("account_address"),
                    )?)?),
                    Some(opt_value_to_string(base_type.get("module_name"))?),
                    Some(opt_value_to_string(base_type.get("struct_name"))?),
                )
            } else {
                anyhow::bail!("could not determine base");
            }
        } else {
            (
                Some(opt_value_to_string(type_data.get("base_name_generic"))?),
                None,
                None,
                None,
            )
        };
    let base_module_name =
        base_module_name_hex.map(|s| hex_to_string(s.as_str()).expect("Expected hex string"));
    let base_struct_name =
        base_struct_name_hex.map(|s| hex_to_string(s.as_str()).expect("Expected hex string"));

    let (quote_account_address, quote_module_name_hex, quote_struct_name_hex) =
        if let Some(quote_type) = type_data.get("quote_type") {
            (
                strip_hex_number(opt_value_to_string(quote_type.get("account_address"))?)?,
                opt_value_to_string(quote_type.get("module_name"))?,
                opt_value_to_string(quote_type.get("struct_name"))?,
            )
        } else {
            anyhow::bail!("could not determine quote");
        };
    let quote_module_name = hex_to_string(&quote_module_name_hex)?;
    let quote_struct_name = hex_to_string(&quote_struct_name_hex)?;

    let recognized_market_event = RecognizedMarketEvent {
        txn_version,
        event_idx,
        market_id,
        time,
        base_name_generic,
        base_account_address,
        base_module_name,
        base_struct_name,
        quote_account_address,
        quote_module_name,
        quote_struct_name,
        lot_size,
        tick_size,
        min_size,
        underwriter_id: Some(underwriter_id),
    };

    Ok(recognized_market_event)
}

fn event_data_to_market_registration_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    underwriter_id: BigDecimal,
) -> anyhow::Result<MarketRegistrationEvent> {
    let market_id = opt_value_to_big_decimal(event.data.get("market_id"))?;
    let lot_size = opt_value_to_big_decimal(event.data.get("lot_size"))?;
    let tick_size = opt_value_to_big_decimal(event.data.get("tick_size"))?;
    let min_size = opt_value_to_big_decimal(event.data.get("min_size"))?;
    let (base_name_generic, base_account_address, base_module_name_hex, base_struct_name_hex) =
        if opt_value_to_string(event.data.get("base_name_generic"))?.is_empty() {
            if let Some(base_type) = event.data.get("base_type") {
                (
                    None,
                    Some(strip_hex_number(opt_value_to_string(
                        base_type.get("account_address"),
                    )?)?),
                    Some(opt_value_to_string(base_type.get("module_name"))?),
                    Some(opt_value_to_string(base_type.get("struct_name"))?),
                )
            } else {
                anyhow::bail!("could not determine base");
            }
        } else {
            (
                Some(opt_value_to_string(event.data.get("base_name_generic"))?),
                None,
                None,
                None,
            )
        };
    let base_module_name =
        base_module_name_hex.map(|s| hex_to_string(s.as_str()).expect("Expected hex string"));
    let base_struct_name =
        base_struct_name_hex.map(|s| hex_to_string(s.as_str()).expect("Expected hex string"));

    let (quote_account_address, quote_module_name_hex, quote_struct_name_hex) =
        if let Some(quote_type) = event.data.get("quote_type") {
            (
                strip_hex_number(opt_value_to_string(quote_type.get("account_address"))?)?,
                opt_value_to_string(quote_type.get("module_name"))?,
                opt_value_to_string(quote_type.get("struct_name"))?,
            )
        } else {
            anyhow::bail!("could not determine quote");
        };
    let quote_module_name = hex_to_string(&quote_module_name_hex)?;
    let quote_struct_name = hex_to_string(&quote_struct_name_hex)?;

    let market_registration_event = MarketRegistrationEvent {
        txn_version,
        event_idx,
        market_id,
        time,
        base_name_generic,
        base_account_address,
        base_module_name,
        base_struct_name,
        quote_account_address,
        quote_module_name,
        quote_struct_name,
        lot_size,
        tick_size,
        min_size,
        underwriter_id,
    };

    Ok(market_registration_event)
}

fn event_data_to_place_market_order_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    custodian_id: BigDecimal,
) -> anyhow::Result<PlaceMarketOrderEvent> {
    let order_id = opt_value_to_big_decimal(event.data.get("order_id"))?;
    let direction = event.data.get("direction").unwrap().as_bool().unwrap();
    let market_id = opt_value_to_big_decimal(event.data.get("market_id"))?;
    let size = opt_value_to_big_decimal(event.data.get("size"))?;
    let self_match_behavior = opt_value_to_i16(event.data.get("self_match_behavior"))?;
    let user = strip_hex_number(opt_value_to_string(event.data.get("user"))?)?;
    let integrator = strip_hex_number(opt_value_to_string(event.data.get("integrator"))?)?;

    let place_market_order_event = PlaceMarketOrderEvent {
        txn_version,
        event_idx,
        market_id,
        time,
        user,
        custodian_id,
        order_id,
        direction,
        size,
        self_match_behavior,
        integrator,
    };

    Ok(place_market_order_event)
}

fn event_data_to_place_limit_order_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    custodian_id: BigDecimal,
) -> anyhow::Result<PlaceLimitOrderEvent> {
    let market_id = opt_value_to_big_decimal(event.data.get("market_id"))?;
    let user = strip_hex_number(opt_value_to_string(event.data.get("user"))?)?;
    let integrator = strip_hex_number(opt_value_to_string(event.data.get("integrator"))?)?;
    let order_id = opt_value_to_big_decimal(event.data.get("order_id"))?;
    let side = opt_value_to_bool(event.data.get("side"))?;
    let restriction = opt_value_to_i16(event.data.get("restriction"))?;
    let self_match_behavior = opt_value_to_i16(event.data.get("self_match_behavior"))?;
    let price = opt_value_to_big_decimal(event.data.get("price"))?;
    let initial_size = opt_value_to_big_decimal(event.data.get("size"))?;
    let size = opt_value_to_big_decimal(event.data.get("remaining_size"))?;

    let place_limit_order_event = PlaceLimitOrderEvent {
        txn_version,
        event_idx,
        time,
        user,
        integrator,
        custodian_id,
        order_id,
        side,
        market_id,
        price,
        initial_size,
        size,
        restriction,
        self_match_behavior,
    };

    Ok(place_limit_order_event)
}

fn event_data_to_place_swap_order_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
) -> anyhow::Result<PlaceSwapOrderEvent> {
    let market_id = opt_value_to_big_decimal(event.data.get("market_id"))?;
    let order_id = opt_value_to_big_decimal(event.data.get("order_id"))?;
    let direction = opt_value_to_bool(event.data.get("direction"))?;
    let integrator = strip_hex_number(opt_value_to_string(event.data.get("integrator"))?)?;
    let min_base = opt_value_to_big_decimal(event.data.get("min_base"))?;
    let max_base = opt_value_to_big_decimal(event.data.get("max_base"))?;
    let min_quote = opt_value_to_big_decimal(event.data.get("min_quote"))?;
    let max_quote = opt_value_to_big_decimal(event.data.get("max_quote"))?;
    let limit_price = opt_value_to_big_decimal(event.data.get("limit_price"))?;
    let signing_account =
        strip_hex_number(opt_value_to_string(event.data.get("signing_account"))?)?;

    let place_swap_order_event = PlaceSwapOrderEvent {
        txn_version,
        event_idx,
        time,
        integrator,
        order_id,
        market_id,
        min_base,
        max_base,
        min_quote,
        max_quote,
        direction,
        limit_price,
        signing_account,
    };

    Ok(place_swap_order_event)
}

fn event_data_to_taker_fill_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
) -> anyhow::Result<TakerFillEvent> {
    let emit_address = strip_hex_number(event.account_address.to_string())?;
    let user = strip_hex_number(opt_value_to_string(event.data.get("user"))?)?;

    // Parse and log each numeric field individually to identify overflow source
    let question_id = opt_value_to_big_decimal(event.data.get("question_id"))?;
    tracing::trace!(
        "Parsed question_id: {} (raw: {:?})",
        question_id,
        event.data.get("question_id")
    );

    let token = opt_value_to_bool(event.data.get("token"))?;
    let side = opt_value_to_bool(event.data.get("side"))?;

    let size = opt_value_to_big_decimal(event.data.get("size"))?;
    tracing::trace!("Parsed size: {} (raw: {:?})", size, event.data.get("size"));

    let market_order_id = opt_value_to_big_decimal(event.data.get("market_order_id"))?;
    tracing::trace!(
        "Parsed market_order_id: {} (raw: {:?})",
        market_order_id,
        event.data.get("market_order_id")
    );

    let base_traded = opt_value_to_big_decimal(event.data.get("base_traded"))?;
    tracing::trace!(
        "Parsed base_traded: {} (raw: {:?})",
        base_traded,
        event.data.get("base_traded")
    );

    let quote_traded = opt_value_to_big_decimal(event.data.get("quote_traded"))?;
    tracing::trace!(
        "Parsed quote_traded: {} (raw: {:?})",
        quote_traded,
        event.data.get("quote_traded")
    );

    let fees = opt_value_to_big_decimal(event.data.get("fees"))?;
    tracing::trace!("Parsed fees: {} (raw: {:?})", fees, event.data.get("fees"));

    let was_flipped = opt_value_to_bool(event.data.get("was_flipped"))?;

    // Log the complete event data for debugging
    tracing::trace!(
        "Creating TakerFillEvent: txn_version={}, event_idx={}, user={}, question_id={}, size={}, market_order_id={}, base_traded={}, quote_traded={}, fees={}",
        txn_version,
        event_idx,
        user,
        question_id,
        size,
        market_order_id,
        base_traded,
        quote_traded,
        fees
    );

    let taker_fill_event = TakerFillEvent {
        txn_version,
        event_idx,
        emit_address,
        time,
        user,
        question_id,
        token,
        side,
        size,
        market_order_id,
        base_traded,
        quote_traded,
        fees,
        was_flipped,
    };

    Ok(taker_fill_event)
}

fn event_data_to_split_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
) -> anyhow::Result<SplitEvent> {
    let emit_address = strip_hex_number(event.account_address.to_string())?;
    let user = strip_hex_number(opt_value_to_string(event.data.get("user"))?)?;
    let question_id = opt_value_to_big_decimal(event.data.get("question_id"))?;
    let amount = opt_value_to_big_decimal(event.data.get("amount"))?;

    let split_event = SplitEvent {
        txn_version,
        event_idx,
        emit_address,
        time,
        user,
        question_id,
        amount,
    };

    Ok(split_event)
}

fn event_data_to_merge_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
) -> anyhow::Result<MergeEvent> {
    let emit_address = strip_hex_number(event.account_address.to_string())?;
    let user = strip_hex_number(opt_value_to_string(event.data.get("user"))?)?;
    let question_id = opt_value_to_big_decimal(event.data.get("question_id"))?;
    let amount = opt_value_to_big_decimal(event.data.get("amount"))?;

    let merge_event = MergeEvent {
        txn_version,
        event_idx,
        emit_address,
        time,
        user,
        question_id,
        amount,
    };

    Ok(merge_event)
}

fn event_data_to_settlement_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
) -> anyhow::Result<SettlementEvent> {
    let emit_address = strip_hex_number(event.account_address.to_string())?;
    let question_id = opt_value_to_big_decimal(event.data.get("question_id"))?;
    let settlement_price = opt_value_to_big_decimal(event.data.get("settlement_price"))?;

    let settlement_event = SettlementEvent {
        txn_version,
        event_idx,
        emit_address,
        time,
        question_id,
        settlement_price,
    };

    Ok(settlement_event)
}

fn event_data_to_question_creation_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
) -> anyhow::Result<QuestionCreationEvent> {
    let emit_address = strip_hex_number(event.account_address.to_string())?;
    let question_id = opt_value_to_big_decimal(event.data.get("question_id"))?;
    let yes_token_market_id = opt_value_to_big_decimal(event.data.get("yes_token_market_id"))?;
    let no_token_market_id = opt_value_to_big_decimal(event.data.get("no_token_market_id"))?;
    let question_creator =
        strip_hex_number(opt_value_to_string(event.data.get("question_creator"))?)?;
    let lot_size = opt_value_to_big_decimal(event.data.get("lot_size"))?;
    let tick_size = opt_value_to_big_decimal(event.data.get("tick_size"))?;
    let min_order_size = opt_value_to_big_decimal(event.data.get("min_order_size"))?;
    let decimals = opt_value_to_big_decimal(event.data.get("decimals"))?;
    let metadata = opt_value_to_string(event.data.get("metadata"))?;

    let question_creation_event = QuestionCreationEvent {
        txn_version,
        event_idx,
        emit_address,
        time,
        question_id,
        yes_token_market_id,
        no_token_market_id,
        question_creator,
        lot_size,
        tick_size,
        min_order_size,
        decimals,
        metadata,
    };

    Ok(question_creation_event)
}

fn event_data_to_metadata_update_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
) -> anyhow::Result<MetadataUpdateEvent> {
    let data = event.data.as_object().ok_or(anyhow!("data is not an object"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let metadata = opt_value_to_string(data.get("metadata"))?;

    Ok(MetadataUpdateEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        time,
        question_id,
        metadata,
    })
}

fn event_data_to_question_creator_whitelist_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
) -> anyhow::Result<QuestionCreatorWhitelistEvent> {
    let data = event.data.as_object().ok_or(anyhow!("data is not an object"))?;
    let question_creator = opt_value_to_string(data.get("question_creator"))?;
    let whitelisted = opt_value_to_bool(data.get("whitelisted"))?;

    Ok(QuestionCreatorWhitelistEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        time,
        question_creator,
        whitelisted,
    })
}

fn event_data_to_question_settlement_reset_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
) -> anyhow::Result<QuestionSettlementResetEvent> {
    let data = event.data.as_object().ok_or(anyhow!("data is not an object"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;

    Ok(QuestionSettlementResetEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        time,
        question_id,
    })
}

fn event_data_to_settlement_buffer_time_increased_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
) -> anyhow::Result<SettlementBufferTimeIncreasedEvent> {
    let data = event.data.as_object().ok_or(anyhow!("data is not an object"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let increment = opt_value_to_big_decimal(data.get("increment"))?;

    Ok(SettlementBufferTimeIncreasedEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        time,
        question_id,
        increment,
    })
}

fn event_data_to_collateral_type_registered_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
) -> anyhow::Result<CollateralTypeRegisteredEvent> {
    // Extract collateral type from the event type string
    // Event type format: "address::ctf_market_adapter::CollateralTypeRegisteredEvent<Type>"
    let event_type = &event.type_;
    let collateral_type = if let Some(start) = event_type.find('<') {
        if let Some(end) = event_type.rfind('>') {
            event_type[start + 1..end].to_string()
        } else {
            "Unknown".to_string()
        }
    } else {
        "Unknown".to_string()
    };

    Ok(CollateralTypeRegisteredEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        collateral_type,
        time,
    })
}

fn event_data_to_question_created_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
) -> anyhow::Result<QuestionCreatedEvent> {
    let data = event.data.as_object().ok_or(anyhow!("data is not an object"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let yes_token_market_id = opt_value_to_big_decimal(data.get("yes_token_market_id"))?;
    let no_token_market_id = opt_value_to_big_decimal(data.get("no_token_market_id"))?;

    Ok(QuestionCreatedEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        time,
        question_id,
        yes_token_market_id,
        no_token_market_id,
    })
}

fn event_data_to_deposit_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
) -> anyhow::Result<DepositEvent> {
    let data = event.data.as_object().ok_or(anyhow!("data is not an object"))?;
    let user = opt_value_to_string(data.get("user"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let token = opt_value_to_bool(data.get("token"))?;
    let amount = opt_value_to_big_decimal(data.get("amount"))?;

    Ok(DepositEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        time,
        user,
        question_id,
        token,
        amount,
    })
}

fn event_data_to_withdraw_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
) -> anyhow::Result<WithdrawEvent> {
    let data = event.data.as_object().ok_or(anyhow!("data is not an object"))?;
    let user = opt_value_to_string(data.get("user"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let token = opt_value_to_bool(data.get("token"))?;
    let amount = opt_value_to_big_decimal(data.get("amount"))?;

    Ok(WithdrawEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        time,
        user,
        question_id,
        token,
        amount,
    })
}

fn event_data_to_redemption_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
) -> anyhow::Result<RedemptionEvent> {
    let data = event.data.as_object().ok_or(anyhow!("data is not an object"))?;
    let user = opt_value_to_string(data.get("user"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let yes_token_amount = opt_value_to_big_decimal(data.get("yes_token_amount"))?;
    let no_token_amount = opt_value_to_big_decimal(data.get("no_token_amount"))?;
    let redemption_amount = opt_value_to_big_decimal(data.get("redemption_amount"))?;

    Ok(RedemptionEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        time,
        user,
        question_id,
        yes_token_amount,
        no_token_amount,
        redemption_amount,
    })
}

fn event_data_to_taker_fee_withdrawal_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
) -> anyhow::Result<TakerFeeWithdrawalEvent> {
    let data = event.data.as_object().ok_or(anyhow!("data is not an object"))?;
    let integrator = opt_value_to_string(data.get("user"))?; // Changed from "integrator" to "user"
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let amount = opt_value_to_big_decimal(data.get("amount"))?;

    Ok(TakerFeeWithdrawalEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        time,
        integrator,
        question_id,
        amount,
    })
}

fn event_data_to_question_creator_credits_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
) -> anyhow::Result<QuestionCreatorCreditsEvent> {
    let data = event.data.as_object().ok_or(anyhow!("data is not an object"))?;
    let question_creator = opt_value_to_string(data.get("question_creator"))?;
    let credits = opt_value_to_big_decimal(data.get("credits"))?;

    Ok(QuestionCreatorCreditsEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        time,
        question_creator,
        credits,
    })
}

fn event_data_to_question_creator_ban_status_change_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
) -> anyhow::Result<QuestionCreatorBanStatusChangeEvent> {
    let data = event.data.as_object().ok_or(anyhow!("data is not an object"))?;
    let question_creator = opt_value_to_string(data.get("question_creator"))?;
    let banned = opt_value_to_bool(data.get("banned"))?;

    Ok(QuestionCreatorBanStatusChangeEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        time,
        question_creator,
        banned,
    })
}

fn event_data_to_question_holdback_params_update_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
) -> anyhow::Result<QuestionHoldbackParamsUpdateEvent> {
    let data = event.data.as_object().ok_or(anyhow!("data is not an object"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let holdback_params = opt_value_to_string(data.get("holdback_params"))?;

    Ok(QuestionHoldbackParamsUpdateEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        time,
        question_id,
        holdback_params,
    })
}

fn event_data_to_question_taker_fees_withdrawn_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
) -> anyhow::Result<QuestionTakerFeesWithdrawnEvent> {
    let data = event.data.as_object().ok_or(anyhow!("data is not an object"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;

    Ok(QuestionTakerFeesWithdrawnEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        time,
        question_id,
    })
}

fn event_data_to_question_holdback_release_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
) -> anyhow::Result<QuestionHoldbackReleaseEvent> {
    let data = event.data.as_object().ok_or(anyhow!("data is not an object"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;

    Ok(QuestionHoldbackReleaseEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        time,
        question_id,
    })
}

fn event_data_to_question_protocol_fee_params_update_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
) -> anyhow::Result<QuestionProtocolFeeParamsUpdateEvent> {
    let data = event.data.as_object().ok_or(anyhow!("data is not an object"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let protocol_fee_params = opt_value_to_string(data.get("protocol_fee_params"))?;

    Ok(QuestionProtocolFeeParamsUpdateEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        time,
        question_id,
        protocol_fee_params,
    })
}

fn event_data_to_question_creator_fee_params_update_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
) -> anyhow::Result<QuestionCreatorFeeParamsUpdateEvent> {
    let data = event.data.as_object().ok_or(anyhow!("data is not an object"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let creator_fee_params = opt_value_to_string(data.get("creator_fee_params"))?;

    Ok(QuestionCreatorFeeParamsUpdateEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        time,
        question_id,
        creator_fee_params,
    })
}

fn event_data_to_question_profit_discount_params_update_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
) -> anyhow::Result<QuestionProfitDiscountParamsUpdateEvent> {
    let data = event.data.as_object().ok_or(anyhow!("data is not an object"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let profit_discount_params = opt_value_to_string(data.get("profit_discount_params"))?;
    let profit_discount_tier_thresholds = opt_value_to_string(data.get("profit_discount_tier_thresholds"))?;

    Ok(QuestionProfitDiscountParamsUpdateEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        time,
        question_id,
        profit_discount_params,
        profit_discount_tier_thresholds,
    })
}

fn event_data_to_question_maker_volume_discount_params_update_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
) -> anyhow::Result<QuestionMakerVolumeDiscountParamsUpdateEvent> {
    let data = event.data.as_object().ok_or(anyhow!("data is not an object"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let maker_volume_discount_params = opt_value_to_string(data.get("maker_volume_discount_params"))?;
    let maker_volume_discount_tier_thresholds = opt_value_to_string(data.get("maker_volume_discount_tier_thresholds"))?;

    Ok(QuestionMakerVolumeDiscountParamsUpdateEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        time,
        question_id,
        maker_volume_discount_params,
        maker_volume_discount_tier_thresholds,
    })
}

fn event_data_to_fees_charged_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
) -> anyhow::Result<FeesChargedEvent> {
    let data = event.data.as_object().ok_or(anyhow!("data is not an object"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let chargeable_amount = opt_value_to_big_decimal(data.get("chargeable_amount"))?;
    let protocol_fees = opt_value_to_big_decimal(data.get("protocol_fees"))?;
    let question_creator_fees = opt_value_to_big_decimal(data.get("question_creator_fees"))?;
    let holdback = opt_value_to_big_decimal(data.get("holdback"))?;

    Ok(FeesChargedEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        time,
        question_id,
        chargeable_amount,
        protocol_fees,
        question_creator_fees,
        holdback,
    })
}

fn event_data_to_creator_reward_withdrawal_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
) -> anyhow::Result<CreatorRewardWithdrawalEvent> {
    let data = event.data.as_object().ok_or(anyhow!("data is not an object"))?;
    let question_creator = opt_value_to_string(data.get("question_creator"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let amount_withdrawn = opt_value_to_big_decimal(data.get("amount_withdrawn"))?;
    let holdback = opt_value_to_bool(data.get("holdback"))?;

    Ok(CreatorRewardWithdrawalEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        time,
        question_creator,
        question_id,
        amount_withdrawn,
        holdback,
    })
}

fn event_data_to_protocol_fees_withdrawal_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
) -> anyhow::Result<ProtocolFeesWithdrawalEvent> {
    let data = event.data.as_object().ok_or(anyhow!("data is not an object"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let amount = opt_value_to_big_decimal(data.get("amount"))?;

    Ok(ProtocolFeesWithdrawalEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        time,
        question_id,
        amount,
    })
}

fn event_data_to_holdback_withdrawal_to_protocol_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
) -> anyhow::Result<HoldbackWithdrawalToProtocolEvent> {
    let data = event.data.as_object().ok_or(anyhow!("data is not an object"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let amount = opt_value_to_big_decimal(data.get("amount"))?;

    Ok(HoldbackWithdrawalToProtocolEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        time,
        question_id,
        amount,
    })
}

#[async_trait]
impl ProcessorTrait for EconiaTransactionProcessor {
    fn name(&self) -> &'static str {
        NAME
    }

    async fn process_transactions(
        &self,
        transactions: Vec<Transaction>,
        start_version: u64,
        end_version: u64,
        _: Option<u64>,
    ) -> anyhow::Result<ProcessingResult> {
        let start_time = Utc::now();
        tracing::info!(
            "Starting Econia processor for versions {} to {} with {} transactions",
            start_version,
            end_version,
            transactions.len()
        );

        let mut conn = self.get_conn().await;

        // Create a hashmap to store block_height to timestamp.
        let mut block_height_to_timestamp: HashMap<i64, DateTime<Utc>> = HashMap::new();
        let mut user_transactions = vec![];
        for txn in &transactions {
            let txn_version = txn.version as i64;
            let block_height = txn.block_height as i64;
            let txn_data = txn.txn_data.as_ref();
            if let Some(TxnData::User(_)) = txn_data {
                block_height_to_timestamp.insert(
                    block_height,
                    DateTime::from_naive_utc_and_offset(
                        parse_timestamp(txn.timestamp.as_ref().unwrap(), txn_version),
                        Utc,
                    ),
                );
                user_transactions.push(txn);
            }
        }

        tracing::info!(
            "Processed {} user transactions out of {} total transactions",
            user_transactions.len(),
            transactions.len()
        );

        let econia_address = strip_hex_number(self.config.econia_address.clone())?;
        let market_accounts_type_string = format!("{econia_address}::user::MarketAccounts");
        let market_account_type_string = format!("{econia_address}::user::MarketAccount");

        let cancel_order_type = format!("{}::user::CancelOrderEvent", econia_address);
        let change_order_size_type = format!("{}::user::ChangeOrderSizeEvent", econia_address);
        let fill_type = format!("{}::user::FillEvent", econia_address);
        let market_registration_type =
            format!("{}::registry::MarketRegistrationEvent", econia_address);
        let place_limit_order_type = format!("{}::user::PlaceLimitOrderEvent", econia_address);
        let place_market_order_type = format!("{}::user::PlaceMarketOrderEvent", econia_address);
        let _place_swap_order_type = format!("{}::market::PlaceSwapOrderEvent", econia_address);
        let recognized_market_type = format!("{}::registry::RecognizedMarketEvent", econia_address);

        let prediction_market_address =
            strip_hex_number(self.config.prediction_market_address.clone())?;
        let taker_fill_type = format!(
            "{}::ctf_market_adapter::FillEvent",
            prediction_market_address
        );
        let split_type = format!(
            "{}::ctf_market_adapter::SplitEvent",
            prediction_market_address
        );
        let merge_type = format!(
            "{}::ctf_market_adapter::MergeEvent",
            prediction_market_address
        );
        let settlement_type = format!(
            "{}::ctf::QuestionSettlementEvent",
            prediction_market_address
        );

        let prediction_market_deployer_address =
            strip_hex_number(self.config.prediction_market_deployer_address.clone())?;
        let question_creation_type = format!(
            "{}::connector::QuestionCreationEvent",
            prediction_market_deployer_address
        );
        let metadata_update_type = format!(
            "{}::registry::QuestionMetadataUpdateEvent",
            prediction_market_deployer_address
        );

        // New prediction market event types
        let question_creator_whitelist_type = format!(
            "{}::registry::QuestionCreatorWhitelistEvent",
            prediction_market_deployer_address
        );
        let question_settlement_reset_type = format!(
            "{}::ctf::QuestionSettlementResetEvent",
            prediction_market_address
        );
        let settlement_buffer_time_increased_type = format!(
            "{}::ctf::SettlementBufferTimeIncreasedEvent",
            prediction_market_address
        );
        let collateral_type_registered_type = format!(
            "{}::ctf_market_adapter::CollateralTypeRegisteredEvent",
            prediction_market_address
        );
        let question_created_type = format!(
            "{}::ctf_market_adapter::QuestionCreatedEvent",
            prediction_market_address
        );
        let deposit_type = format!(
            "{}::ctf_market_adapter::DepositEvent",
            prediction_market_address
        );
        let withdraw_type = format!(
            "{}::ctf_market_adapter::WithdrawEvent",
            prediction_market_address
        );
        let redemption_type = format!(
            "{}::ctf_market_adapter::RedemptionEvent",
            prediction_market_address
        );
        let taker_fee_withdrawal_type = format!(
            "{}::connector::TakerFeeWithdrawalEvent",
            prediction_market_deployer_address
        );
        let question_creator_credits_type = format!(
            "{}::creator::QuestionCreatorCreditsEvent",
            prediction_market_deployer_address
        );
        let question_creator_ban_status_change_type = format!(
            "{}::creator::QuestionCreatorBanStatusChangeEvent",
            prediction_market_deployer_address
        );
        let question_holdback_params_update_type = format!(
            "{}::registry::QuestionHoldbackParamsUpdateEvent",
            prediction_market_deployer_address
        );
        let question_taker_fees_withdrawn_type = format!(
            "{}::registry::QuestionTakerFeesWithdrawnEvent",
            prediction_market_deployer_address
        );
        let question_holdback_release_type = format!(
            "{}::registry::QuestionHoldbackReleaseEvent",
            prediction_market_deployer_address
        );
        let question_protocol_fee_params_update_type = format!(
            "{}::registry::QuestionProtocolFeeParamsUpdateEvent",
            prediction_market_deployer_address
        );
        let question_creator_fee_params_update_type = format!(
            "{}::registry::QuestionCreatorFeeParamsUpdateEvent",
            prediction_market_deployer_address
        );
        let question_profit_discount_params_update_type = format!(
            "{}::registry::QuestionProfitDiscountParamsUpdateEvent",
            prediction_market_deployer_address
        );
        let question_maker_volume_discount_params_update_type = format!(
            "{}::registry::QuestionMakerVolumeDiscountParamsUpdateEvent",
            prediction_market_deployer_address
        );
        let fees_charged_type = format!(
            "{}::fees::FeesChargedEvent",
            prediction_market_deployer_address
        );
        let creator_reward_withdrawal_type = format!(
            "{}::fees::CreatorRewardWithdrawalEvent",
            prediction_market_deployer_address
        );
        let protocol_fees_withdrawal_type = format!(
            "{}::fees::ProtocolFeesWithdrawalEvent",
            prediction_market_deployer_address
        );
        let holdback_withdrawal_to_protocol_type = format!(
            "{}::fees::HoldbackWithdrawalToProtocolEvent",
            prediction_market_deployer_address
        );

        let underwriter_id = self.config.underwriter_id.clone();
        let custodian_id = self.config.custodian_id.clone();

        // TODO: change back to debug
        tracing::info!(
            "Configuration: econia_address={}, prediction_market_address={}, underwriter_id={}, custodian_id={}",
            econia_address,
            prediction_market_address,
            underwriter_id,
            custodian_id
        );

        let mut balance_updates = vec![];
        let mut cancel_order_events = vec![];
        let mut change_order_size_events = vec![];
        let mut fill_events = vec![];
        let mut market_account_handles = vec![];
        let mut market_registration_events = vec![];
        let mut place_limit_order_events = vec![];
        let mut place_market_order_events = vec![];
        let place_swap_order_events = vec![];
        let mut recognized_market_events = vec![];

        let mut taker_fill_events = vec![];
        let mut split_events = vec![];
        let mut merge_events = vec![];
        let mut settlement_events = vec![];
        let mut question_creation_events = vec![];
        let mut metadata_update_events = vec![];

        // New prediction market event vectors
        let mut question_creator_whitelist_events = vec![];
        let mut question_settlement_reset_events = vec![];
        let mut settlement_buffer_time_increased_events = vec![];
        let mut collateral_type_registered_events = vec![];
        let mut question_created_events = vec![];
        let mut deposit_events = vec![];
        let mut withdraw_events = vec![];
        let mut redemption_events = vec![];
        let mut taker_fee_withdrawal_events = vec![];
        let mut question_creator_credits_events = vec![];
        let mut question_creator_ban_status_change_events = vec![];
        let mut question_holdback_params_update_events = vec![];
        let mut question_taker_fees_withdrawn_events = vec![];
        let mut question_holdback_release_events = vec![];
        let mut question_protocol_fee_params_update_events = vec![];
        let mut question_creator_fee_params_update_events = vec![];
        let mut question_profit_discount_params_update_events = vec![];
        let mut question_maker_volume_discount_params_update_events = vec![];
        let mut fees_charged_events = vec![];
        let mut creator_reward_withdrawal_events = vec![];
        let mut protocol_fees_withdrawal_events = vec![];
        let mut holdback_withdrawal_to_protocol_events = vec![];

        let mut processed_events = 0;
        let mut skipped_events = 0;

        for (txn_index, txn) in user_transactions.iter().enumerate() {
            let time = *block_height_to_timestamp
                .get(&txn.block_height.try_into().unwrap())
                .expect("No block time");
            let txn_version = txn.version as i64;
            let block_height = txn.block_height as i64;
            let txn_data = txn.txn_data.as_ref().expect("Txn Data doesn't exit!");
            let default = vec![];
            let raw_events = match txn_data {
                TxnData::BlockMetadata(tx_inner) => &tx_inner.events,
                TxnData::Genesis(tx_inner) => &tx_inner.events,
                TxnData::User(tx_inner) => &tx_inner.events,
                _ => &default,
            };
            let events = EventModel::from_events(raw_events, txn_version, block_height);

            tracing::trace!(
                "Processing transaction {}/{}: version={}, block_height={}, events={}",
                txn_index + 1,
                user_transactions.len(),
                txn_version,
                block_height,
                events.len()
            );

            for (index, event) in events.iter().enumerate() {
                let split = event.type_.split_once("::");
                let (address, tail) = if let Some(e) = split {
                    e
                } else {
                    skipped_events += 1;
                    continue;
                };
                let address = if let Ok(addr) = strip_hex_number(address.to_string()) {
                    addr
                } else {
                    skipped_events += 1;
                    continue;
                };
                let event_type = format!("{address}::{tail}");
                let txn_version = BigDecimal::from(txn.version);
                let event_idx = BigDecimal::from(index as u64);

                processed_events += 1;

                tracing::trace!(
                    "Processing event {}/{}: type={}, address={}, data={:?}",
                    index + 1,
                    events.len(),
                    event_type,
                    address,
                    event.data
                );

                if event_type == recognized_market_type {
                    let event_underwriter_id =
                        opt_value_to_big_decimal(event.data.get("underwriter_id"))?;
                    if event_underwriter_id != underwriter_id {
                        tracing::trace!(
                            "Skipping recognized market event: underwriter_id mismatch (expected={}, got={})",
                            underwriter_id,
                            event_underwriter_id
                        );
                        continue;
                    }
                    recognized_market_events.push(event_data_to_recognized_market_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                        underwriter_id.clone(),
                    )?);
                } else if event_type == cancel_order_type {
                    let event_custodian_id =
                        opt_value_to_big_decimal(event.data.get("custodian_id"))?;
                    if event_custodian_id != custodian_id {
                        tracing::trace!(
                            "Skipping cancel order event: custodian_id mismatch (expected={}, got={})",
                            custodian_id,
                            event_custodian_id
                        );
                        continue;
                    }
                    cancel_order_events.push(event_data_to_cancel_order_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                        custodian_id.clone(),
                    )?);
                } else if event_type == change_order_size_type {
                    let event_custodian_id =
                        opt_value_to_big_decimal(event.data.get("custodian_id"))?;
                    if event_custodian_id != custodian_id {
                        tracing::trace!(
                            "Skipping change order size event: custodian_id mismatch (expected={}, got={})",
                            custodian_id,
                            event_custodian_id
                        );
                        continue;
                    }
                    change_order_size_events.push(event_data_to_change_order_size_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                        custodian_id.clone(),
                    )?);
                } else if event_type == fill_type {
                    let maker_custodian_id =
                        opt_value_to_big_decimal(event.data.get("maker_custodian_id"))?;
                    let taker_custodian_id =
                        opt_value_to_big_decimal(event.data.get("taker_custodian_id"))?;
                    if maker_custodian_id != custodian_id || taker_custodian_id != custodian_id {
                        tracing::trace!(
                            "Skipping fill event: custodian_id mismatch (maker={}, taker={}, expected={})",
                            maker_custodian_id,
                            taker_custodian_id,
                            custodian_id
                        );
                        continue;
                    }
                    fill_events.push(event_data_to_fill_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                        custodian_id.clone(),
                    )?);
                } else if event_type == market_registration_type {
                    let event_underwriter_id =
                        opt_value_to_big_decimal(event.data.get("underwriter_id"))?;
                    if event_underwriter_id != underwriter_id {
                        tracing::trace!(
                            "Skipping market registration event: underwriter_id mismatch (expected={}, got={})",
                            underwriter_id,
                            event_underwriter_id
                        );
                        continue;
                    }
                    market_registration_events.push(event_data_to_market_registration_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                        underwriter_id.clone(),
                    )?);
                } else if event_type == place_limit_order_type {
                    let event_custodian_id =
                        opt_value_to_big_decimal(event.data.get("custodian_id"))?;
                    if event_custodian_id != custodian_id {
                        tracing::trace!(
                            "Skipping place limit order event: custodian_id mismatch (expected={}, got={})",
                            custodian_id,
                            event_custodian_id
                        );
                        continue;
                    }
                    place_limit_order_events.push(event_data_to_place_limit_order_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                        custodian_id.clone(),
                    )?);
                } else if event_type == place_market_order_type {
                    let event_custodian_id =
                        opt_value_to_big_decimal(event.data.get("custodian_id"))?;
                    if event_custodian_id != custodian_id {
                        tracing::trace!(
                            "Skipping place market order event: custodian_id mismatch (expected={}, got={})",
                            custodian_id,
                            event_custodian_id
                        );
                        continue;
                    }
                    place_market_order_events.push(event_data_to_place_market_order_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                        custodian_id.clone(),
                    )?);
                }
                /* else if event_type == place_swap_order_type {
                    place_swap_order_events.push(event_data_to_place_swap_order_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                    )?);
                }  */
                else if event_type == taker_fill_type {
                    taker_fill_events.push(event_data_to_taker_fill_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                    )?);
                } else if event_type == split_type {
                    split_events.push(event_data_to_split_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                    )?);
                } else if event_type == merge_type {
                    merge_events.push(event_data_to_merge_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                    )?);
                } else if event_type == settlement_type {
                    settlement_events.push(event_data_to_settlement_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                    )?);
                } else if event_type == question_creation_type {
                    question_creation_events.push(event_data_to_question_creation_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                    )?);
                } else if event_type == metadata_update_type {
                    metadata_update_events.push(event_data_to_metadata_update_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                    )?);
                } else if event_type == question_creator_whitelist_type {
                    question_creator_whitelist_events.push(event_data_to_question_creator_whitelist_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                    )?);
                } else if event_type == question_settlement_reset_type {
                    question_settlement_reset_events.push(event_data_to_question_settlement_reset_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                    )?);
                } else if event_type == settlement_buffer_time_increased_type {
                    settlement_buffer_time_increased_events.push(event_data_to_settlement_buffer_time_increased_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                    )?);
                } else if event_type_matches_base(&event_type, &collateral_type_registered_type) {
                    collateral_type_registered_events.push(event_data_to_collateral_type_registered_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                    )?);
                } else if event_type == question_created_type {
                    question_created_events.push(event_data_to_question_created_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                    )?);
                } else if event_type == deposit_type {
                    deposit_events.push(event_data_to_deposit_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                    )?);
                } else if event_type == withdraw_type {
                    withdraw_events.push(event_data_to_withdraw_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                    )?);
                } else if event_type == redemption_type {
                    redemption_events.push(event_data_to_redemption_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                    )?);
                } else if event_type == taker_fee_withdrawal_type {
                    taker_fee_withdrawal_events.push(event_data_to_taker_fee_withdrawal_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                    )?);
                } else if event_type == question_creator_credits_type {
                    question_creator_credits_events.push(event_data_to_question_creator_credits_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                    )?);
                } else if event_type == question_creator_ban_status_change_type {
                    question_creator_ban_status_change_events.push(event_data_to_question_creator_ban_status_change_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                    )?);
                } else if event_type == question_holdback_params_update_type {
                    question_holdback_params_update_events.push(event_data_to_question_holdback_params_update_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                    )?);
                } else if event_type == question_taker_fees_withdrawn_type {
                    question_taker_fees_withdrawn_events.push(event_data_to_question_taker_fees_withdrawn_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                    )?);
                } else if event_type == question_holdback_release_type {
                    question_holdback_release_events.push(event_data_to_question_holdback_release_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                    )?);
                } else if event_type == question_protocol_fee_params_update_type {
                    question_protocol_fee_params_update_events.push(event_data_to_question_protocol_fee_params_update_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                    )?);
                } else if event_type == question_creator_fee_params_update_type {
                    question_creator_fee_params_update_events.push(event_data_to_question_creator_fee_params_update_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                    )?);
                } else if event_type == question_profit_discount_params_update_type {
                    question_profit_discount_params_update_events.push(event_data_to_question_profit_discount_params_update_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                    )?);
                } else if event_type == question_maker_volume_discount_params_update_type {
                    question_maker_volume_discount_params_update_events.push(event_data_to_question_maker_volume_discount_params_update_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                    )?);
                } else if event_type == fees_charged_type {
                    fees_charged_events.push(event_data_to_fees_charged_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                    )?);
                } else if event_type == creator_reward_withdrawal_type {
                    creator_reward_withdrawal_events.push(event_data_to_creator_reward_withdrawal_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                    )?);
                } else if event_type == protocol_fees_withdrawal_type {
                    protocol_fees_withdrawal_events.push(event_data_to_protocol_fees_withdrawal_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                    )?);
                } else if event_type == holdback_withdrawal_to_protocol_type {
                    holdback_withdrawal_to_protocol_events.push(event_data_to_holdback_withdrawal_to_protocol_event(
                        event,
                        txn_version,
                        event_idx,
                        time,
                    )?);
                } else {
                    tracing::trace!(
                        "Unhandled event type: {} (txn_version={}, event_idx={})",
                        event_type,
                        txn_version,
                        event_idx
                    );
                }
            }
            // Index transaction write set.
            let info = &txn.info.as_ref().expect("No transaction info");
            let mut write_set_changes = 0;
            let mut market_accounts_found = 0;
            let mut market_accounts_processed = 0;

            for change in &info.changes {
                write_set_changes += 1;
                match change.change.as_ref().expect("No transaction changes") {
                    Change::WriteResource(resource) => {
                        let resource_type = resource.r#type.as_ref().expect("No resource type");
                        if let Ok(address) = strip_hex_number(resource_type.address.to_string()) {
                            let resource_type = format!(
                                "{address}::{}::{}",
                                resource_type.module, resource_type.name
                            );
                            if resource_type == market_accounts_type_string {
                                market_accounts_found += 1;
                                let data: serde_json::Value = serde_json::from_str(&resource.data)
                                    .expect("Failed to parse MarketAccounts");
                                let map_field = data.get("map").expect("No map field");
                                market_account_handles.push(MarketAccountHandle {
                                    user: strip_hex_number(resource.address.clone())?,
                                    handle: strip_hex_number(opt_value_to_string(
                                        map_field.get("handle"),
                                    )?)?,
                                    creation_time: time,
                                });
                                market_accounts_processed += 1;
                            }
                        }
                    },
                    Change::WriteTableItem(write) => {
                        let table_data = write.data.as_ref().expect("No WriteTableItem data");
                        let split = table_data.value_type.split_once("::");
                        let (address, tail) = if let Some(e) = split {
                            e
                        } else {
                            continue;
                        };
                        if let Ok(address) = strip_hex_number(address.to_string()) {
                            let value_type = format!("{address}::{tail}");
                            if value_type != market_account_type_string {
                                continue;
                            }
                            let table_key: serde_json::Value =
                                serde_json::from_str(&table_data.key)
                                    .expect("Failed to parse market account ID to JSON");
                            let market_account_id = u128::from_str(
                                &table_key
                                    .as_str()
                                    .expect("Failed to parse market account ID to string"),
                            )
                            .expect("Failed to parse market account ID to u128");
                            let data: serde_json::Value = serde_json::from_str(&table_data.value)
                                .expect("Failed to parse MarketAccount");
                            balance_updates.push(BalanceUpdate {
                                txn_version: txn_version.into(),
                                handle: strip_hex_number(write.handle.to_string())?,
                                market_id: ((market_account_id >> SHIFT_MARKET_ID) as u64).into(),
                                custodian_id: ((market_account_id & HI_64) as u64).into(),
                                time,
                                base_total: opt_value_to_big_decimal(data.get("base_total"))?,
                                base_available: opt_value_to_big_decimal(
                                    data.get("base_available"),
                                )?,
                                base_ceiling: opt_value_to_big_decimal(data.get("base_ceiling"))?,
                                quote_total: opt_value_to_big_decimal(data.get("quote_total"))?,
                                quote_available: opt_value_to_big_decimal(
                                    data.get("quote_available"),
                                )?,
                                quote_ceiling: opt_value_to_big_decimal(data.get("quote_ceiling"))?,
                            })
                        }
                    },
                    _ => continue,
                }
            }

            if write_set_changes > 0 {
                tracing::trace!(
                    "Transaction {} write set: {} changes, {} market accounts found, {} processed",
                    txn_version,
                    write_set_changes,
                    market_accounts_found,
                    market_accounts_processed
                );
            }
        }

        tracing::info!(
            "Event processing summary: processed={}, skipped={}, balance_updates={}, cancel_orders={}, change_orders={}, fills={}, market_accounts={}, market_registrations={}, limit_orders={}, market_orders={}, swap_orders={}, recognized_markets={}, taker_fills={}, splits={}, merges={}, settlements={}, question_creations={}, metadata_updates={}, question_creator_whitelists={}, question_settlement_resets={}, settlement_buffer_time_increased={}, collateral_type_registered={}, question_created={}, deposits={}, withdraws={}, redemptions={}, taker_fee_withdrawals={}, question_creator_credits={}, question_creator_ban_status_changes={}, question_holdback_params_updates={}, question_taker_fees_withdrawn={}, question_holdback_releases={}, question_protocol_fee_params_updates={}, question_creator_fee_params_updates={}, question_profit_discount_params_updates={}, question_maker_volume_discount_params_updates={}, fees_charged={}, creator_reward_withdrawals={}, protocol_fees_withdrawals={}, holdback_withdrawal_to_protocol={}",
            processed_events,
            skipped_events,
            balance_updates.len(),
            cancel_order_events.len(),
            change_order_size_events.len(),
            fill_events.len(),
            market_account_handles.len(),
            market_registration_events.len(),
            place_limit_order_events.len(),
            place_market_order_events.len(),
            place_swap_order_events.len(),
            recognized_market_events.len(),
            taker_fill_events.len(),
            split_events.len(),
            merge_events.len(),
            settlement_events.len(),
            question_creation_events.len(),
            metadata_update_events.len(),
            question_creator_whitelist_events.len(),
            question_settlement_reset_events.len(),
            settlement_buffer_time_increased_events.len(),
            collateral_type_registered_events.len(),
            question_created_events.len(),
            deposit_events.len(),
            withdraw_events.len(),
            redemption_events.len(),
            taker_fee_withdrawal_events.len(),
            question_creator_credits_events.len(),
            question_creator_ban_status_change_events.len(),
            question_holdback_params_update_events.len(),
            question_taker_fees_withdrawn_events.len(),
            question_holdback_release_events.len(),
            question_protocol_fee_params_update_events.len(),
            question_creator_fee_params_update_events.len(),
            question_profit_discount_params_update_events.len(),
            question_maker_volume_discount_params_update_events.len(),
            fees_charged_events.len(),
            creator_reward_withdrawal_events.len(),
            protocol_fees_withdrawal_events.len(),
            holdback_withdrawal_to_protocol_events.len()
        );

        // Insert to the database all events and write sets.
        let db_start_time = Utc::now();
        tracing::info!("Starting database insertion phase");

        let mut t = conn.build_transaction().serializable();
        for i in 0..MAX_TRANSACTION_RETRIES {
            tracing::debug!(
                "Database transaction attempt {}/{}",
                i + 1,
                MAX_TRANSACTION_RETRIES
            );

            let balance_updates = balance_updates.clone();
            let cancel_order_events = cancel_order_events.clone();
            let change_order_size_events = change_order_size_events.clone();
            let fill_events = fill_events.clone();
            let market_account_handles = market_account_handles.clone();
            let market_registration_events = market_registration_events.clone();
            let place_limit_order_events = place_limit_order_events.clone();
            let place_market_order_events = place_market_order_events.clone();
            let place_swap_order_events = place_swap_order_events.clone();
            let recognized_market_events = recognized_market_events.clone();

            let taker_fill_events = taker_fill_events.clone();
            let split_events = split_events.clone();
            let merge_events = merge_events.clone();
            let settlement_events = settlement_events.clone();
            let question_creation_events = question_creation_events.clone();
            let metadata_update_events = metadata_update_events.clone();

            // New prediction market event vectors
            let question_creator_whitelist_events = question_creator_whitelist_events.clone();
            let question_settlement_reset_events = question_settlement_reset_events.clone();
            let settlement_buffer_time_increased_events = settlement_buffer_time_increased_events.clone();
            let collateral_type_registered_events = collateral_type_registered_events.clone();
            let question_created_events = question_created_events.clone();
            let deposit_events = deposit_events.clone();
            let withdraw_events = withdraw_events.clone();
            let redemption_events = redemption_events.clone();
            let taker_fee_withdrawal_events = taker_fee_withdrawal_events.clone();
            let question_creator_credits_events = question_creator_credits_events.clone();
            let question_creator_ban_status_change_events = question_creator_ban_status_change_events.clone();
            let question_holdback_params_update_events = question_holdback_params_update_events.clone();
            let question_taker_fees_withdrawn_events = question_taker_fees_withdrawn_events.clone();
            let question_holdback_release_events = question_holdback_release_events.clone();
            let question_protocol_fee_params_update_events = question_protocol_fee_params_update_events.clone();
            let question_creator_fee_params_update_events = question_creator_fee_params_update_events.clone();
            let question_profit_discount_params_update_events = question_profit_discount_params_update_events.clone();
            let question_maker_volume_discount_params_update_events = question_maker_volume_discount_params_update_events.clone();
            let fees_charged_events = fees_charged_events.clone();
            let creator_reward_withdrawal_events = creator_reward_withdrawal_events.clone();
            let protocol_fees_withdrawal_events = protocol_fees_withdrawal_events.clone();
            let holdback_withdrawal_to_protocol_events = holdback_withdrawal_to_protocol_events.clone();

            if t.run::<_, Error, _>(|pg_conn| {
                async move {
                    insert_balance_updates(pg_conn, balance_updates).await?;
                    insert_cancel_order_events(pg_conn, cancel_order_events).await?;
                    insert_change_order_size_events(pg_conn, change_order_size_events).await?;
                    insert_fill_events(pg_conn, fill_events).await?;
                    insert_market_account_handles(pg_conn, market_account_handles).await?;
                    insert_market_registration_events(pg_conn, market_registration_events).await?;
                    insert_place_limit_order_events(pg_conn, place_limit_order_events).await?;
                    insert_place_market_order_events(pg_conn, place_market_order_events).await?;
                    insert_place_swap_order_events(pg_conn, place_swap_order_events).await?;
                    insert_recognized_market_events(pg_conn, recognized_market_events).await?;

                    tracing::info!("inserting taker fill events");

                    insert_taker_fill_events(pg_conn, taker_fill_events).await?;

                    tracing::info!("inserting split events");

                    insert_split_events(pg_conn, split_events).await?;

                    tracing::info!("inserting merge events");

                    insert_merge_events(pg_conn, merge_events).await?;
                    insert_settlement_events(pg_conn, settlement_events).await?;
                    insert_question_creation_events(pg_conn, question_creation_events).await?;
                    insert_metadata_update_events(pg_conn, metadata_update_events).await?;

                    // Insert new prediction market events
                    insert_question_creator_whitelist_events(pg_conn, question_creator_whitelist_events).await?;
                    insert_question_settlement_reset_events(pg_conn, question_settlement_reset_events).await?;
                    insert_settlement_buffer_time_increased_events(pg_conn, settlement_buffer_time_increased_events).await?;
                    insert_collateral_type_registered_events(pg_conn, collateral_type_registered_events).await?;
                    insert_question_created_events(pg_conn, question_created_events).await?;
                    insert_deposit_events(pg_conn, deposit_events).await?;
                    insert_withdraw_events(pg_conn, withdraw_events).await?;
                    insert_redemption_events(pg_conn, redemption_events).await?;
                    insert_taker_fee_withdrawal_events(pg_conn, taker_fee_withdrawal_events).await?;
                    insert_question_creator_credits_events(pg_conn, question_creator_credits_events).await?;
                    insert_question_creator_ban_status_change_events(pg_conn, question_creator_ban_status_change_events).await?;
                    insert_question_holdback_params_update_events(pg_conn, question_holdback_params_update_events).await?;
                    insert_question_taker_fees_withdrawn_events(pg_conn, question_taker_fees_withdrawn_events).await?;
                    insert_question_holdback_release_events(pg_conn, question_holdback_release_events).await?;
                    insert_question_protocol_fee_params_update_events(pg_conn, question_protocol_fee_params_update_events).await?;
                    insert_question_creator_fee_params_update_events(pg_conn, question_creator_fee_params_update_events).await?;
                    insert_question_profit_discount_params_update_events(pg_conn, question_profit_discount_params_update_events).await?;
                    insert_question_maker_volume_discount_params_update_events(pg_conn, question_maker_volume_discount_params_update_events).await?;
                    insert_fees_charged_events(pg_conn, fees_charged_events).await?;
                    insert_creator_reward_withdrawal_events(pg_conn, creator_reward_withdrawal_events).await?;
                    insert_protocol_fees_withdrawal_events(pg_conn, protocol_fees_withdrawal_events).await?;
                    insert_holdback_withdrawal_to_protocol_events(pg_conn, holdback_withdrawal_to_protocol_events).await?;

                    Ok(())
                }
                .scope_boxed()
            })
            .await
            .is_ok()
            {
                tracing::info!(
                    "Database transaction completed successfully on attempt {}",
                    i + 1
                );
                break;
            }
            tracing::warn!(
                "Database transaction failed on attempt {}, retrying... (retries left: {})",
                i + 1,
                MAX_TRANSACTION_RETRIES - i - 1
            );
            if i == MAX_TRANSACTION_RETRIES - 1 {
                tracing::error!("All database transaction attempts failed, giving up");
                return Err(anyhow!("could not run transaction, quitting"));
            }
        }
        let db_end_time = Utc::now();
        let db_time_delta = db_end_time.signed_duration_since(&db_start_time);

        let end_time = Utc::now();
        let time_delta = end_time.signed_duration_since(&start_time);

        tracing::info!(
            "Econia processor completed successfully: total_time={:.3}s, db_time={:.3}s, versions={}-{}",
            time_delta.num_milliseconds() as f64 / 1000f64,
            db_time_delta.num_milliseconds() as f64 / 1000f64,
            start_version,
            end_version
        );

        Ok(ProcessingResult::DefaultProcessingResult(
            DefaultProcessingResult {
                start_version,
                end_version,
                last_transaction_timestamp: transactions
                    .last()
                    .map(|e| e.timestamp.clone())
                    .flatten(),
                processing_duration_in_secs: time_delta.num_milliseconds() as f64 / 1000f64,
                db_insertion_duration_in_secs: db_time_delta.num_milliseconds() as f64 / 1000f64,
            },
        ))
    }

    fn connection_pool(&self) -> &Arc<DbPool> {
        &self.connection_pool
    }
}
