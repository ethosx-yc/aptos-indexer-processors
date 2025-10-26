use super::{DefaultProcessingResult, ProcessingResult, ProcessorTrait};
use crate::{
    db::common::models::events_models::events::EventModel,
    utils::{database::DbPool, util::parse_timestamp},
};
use anyhow::anyhow;
use aptos_protos::transaction::v1::{
    move_type::Content, multisig_transaction_payload::Payload as MultisigPayloadType,
    transaction::TxnData, transaction_payload::Payload as PayloadType, write_set_change::Change,
    MoveType, Transaction, TransactionPayload,
};
use async_trait::async_trait;
use bigdecimal::BigDecimal;
use chrono::{DateTime, Utc};
use diesel::{result::Error, QueryResult};
use diesel_async::scoped_futures::ScopedFutureExt;
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use econia_db::{
    models::{
        BalanceUpdate, CancelOrderEvent, ChangeOrderSizeEvent, CollateralTypeRegisteredEvent,
        CreatorRewardWithdrawalEvent, DeployerOwnershipTransferredEvent, DepositEvent,
        DisputeFeeUpdatedEvent, DisputeRaisedEvent, DisputeResolvedResetEvent,
        DisputeResolvedSettlementEvent, FeesChargedEvent, FillEvent, FundsWithdrawnEvent,
        HoldbackWithdrawalToProtocolEvent, LiquidityCreditPriceUpdatedEvent,
        LiquidityCreditSpentEvent, LiquidityCreditsIssuedEvent, LiquidityCreditsPurchasedEvent,
        MarketAccountHandle, MarketRegistrationEvent, MergeEvent, MetadataUpdateEvent,
        PackageFreezeEvent, PackagePublishEvent, PlaceLimitOrderEvent, PlaceMarketOrderEvent,
        PlaceSwapOrderEvent, ProtocolFeesWithdrawalEvent, QuestionCreatedEvent,
        QuestionCreationCreditPriceUpdatedEvent, QuestionCreationCreditsIssuedEvent,
        QuestionCreationCreditsPurchasedEvent, QuestionCreationEvent,
        QuestionCreatorBanStatusChangeEvent, QuestionCreatorCreditsEvent,
        QuestionCreatorFeeParamsUpdateEvent, QuestionCreatorWhitelistEvent,
        QuestionHoldbackParamsUpdateEvent, QuestionHoldbackReleaseEvent,
        QuestionMakerVolumeDiscountParamsUpdateEvent, QuestionProfitDiscountParamsUpdateEvent,
        QuestionProtocolFeeParamsUpdateEvent, QuestionSettlementResetEvent,
        QuestionTakerFeeWithdrawalEvent, QuestionTakerFeesWithdrawnEvent, RecognizedMarketEvent,
        RedemptionEvent, RoleAssignedEvent, RoleRevokedEvent,
        SettlementBufferIncrementUpdatedEvent, SettlementBufferTimeIncreasedEvent, SettlementEvent,
        SplitEvent, SuccessfulDisputeRewardUpdatedEvent, TakerFillEvent,
        UserTakerFeeWithdrawalEvent, WithdrawEvent,
    },
    schema::public::{
        balance_updates_by_handle, cancel_order_events, change_order_size_events,
        collateral_type_registered_events, creator_reward_withdrawal_events,
        deployer_ownership_transferred_events, deposit_events, dispute_fee_updated_events,
        dispute_raised_events, dispute_resolved_reset_events, dispute_resolved_settlement_events,
        fees_charged_events, fill_events, funds_withdrawn_events,
        holdback_withdrawal_to_protocol_events, liquidity_credit_price_updated_events,
        liquidity_credit_spent_events, liquidity_credits_issued_events,
        liquidity_credits_purchased_events, market_account_handles, market_registration_events,
        merge_events, metadata_update_events, package_freeze_events, package_publish_events,
        place_limit_order_events, place_market_order_events, place_swap_order_events,
        protocol_fees_withdrawal_events, question_created_events,
        question_creation_credit_price_updated_events, question_creation_credits_issued_events,
        question_creation_credits_purchased_events, question_creation_events,
        question_creator_ban_status_change_events, question_creator_credits_events,
        question_creator_fee_params_update_events, question_creator_whitelist_events,
        question_holdback_params_update_events, question_holdback_release_events,
        question_maker_volume_discount_params_update_events,
        question_profit_discount_params_update_events, question_protocol_fee_params_update_events,
        question_settlement_reset_events, question_taker_fee_withdrawal_events,
        question_taker_fees_withdrawn_events, recognized_market_events, redemption_events,
        role_assigned_events, role_revoked_events, settlement_buffer_increment_updated_events,
        settlement_buffer_time_increased_events, settlement_events, split_events,
        successful_dispute_reward_updated_events, taker_fill_events, user_taker_fee_withdrawal_events,
        withdraw_events,
    },
};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    fmt::Debug,
    str::FromStr,
    sync::Arc,
};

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
    pub prediction_market_addresses: Vec<String>,
    pub prediction_market_deployer_addresses: Vec<String>,
    pub dispute_handler_addresses: Vec<String>,
    pub underwriter_ids: Vec<BigDecimal>,
    pub custodian_ids: Vec<BigDecimal>,
    pub prediction_market_deployer_controller_address: String,
    pub question_creation_credit_dispenser_addresses: Vec<String>,
    pub liquidity_credit_dispenser_addresses: Vec<String>,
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

/// Extracts type arguments from a single MoveType recursively
fn extract_type_arguments_from_move_type(type_arg: &MoveType) -> Vec<String> {
    let mut type_args = Vec::new();

    if let Some(content) = &type_arg.content {
        match content {
            Content::Struct(struct_tag) => {
                // Build the main struct type
                let mut type_arg_string = format!(
                    "{}::{}::{}",
                    struct_tag.address, struct_tag.module, struct_tag.name
                );

                // Add generic type parameters if they exist
                if !struct_tag.generic_type_params.is_empty() {
                    let generic_params: Vec<String> = struct_tag
                        .generic_type_params
                        .iter()
                        .flat_map(|generic_param| {
                            extract_type_arguments_from_move_type(generic_param)
                        })
                        .collect();

                    if !generic_params.is_empty() {
                        type_arg_string.push('<');
                        type_arg_string.push_str(&generic_params.join(","));
                        type_arg_string.push('>');
                    }
                }

                type_args.push(type_arg_string);

                // Also extract individual generic types for the complete list
                for generic_param in &struct_tag.generic_type_params {
                    type_args.extend(extract_type_arguments_from_move_type(generic_param));
                }
            },
            _ => {
                // For other types (Vector, Reference, etc.), we might want to handle them
                // For now, we'll skip them as they're not struct types
                tracing::trace!("Skipping non-struct type argument: {:?}", content);
            },
        }
    }

    type_args
}

/// Extracts type arguments from transaction payload and returns them as a vector of strings.
/// For EntryFunctionPayload: extracts from type_arguments field
/// For ScriptPayload: extracts from type_arguments field
/// For MultisigPayload: extracts from nested transaction payload
/// Returns empty vector if no type arguments found or unsupported payload type
fn extract_type_arguments_from_payload(payload: &TransactionPayload, version: i64) -> Vec<String> {
    let mut type_args = Vec::new();

    if payload.payload.as_ref().is_none() {
        return type_args;
    }

    match payload.payload.as_ref().unwrap() {
        PayloadType::EntryFunctionPayload(inner) => {
            // Directly access type_arguments from EntryFunctionPayload
            for type_arg in &inner.type_arguments {
                type_args.extend(extract_type_arguments_from_move_type(type_arg));
            }
        },
        PayloadType::ScriptPayload(inner) => {
            // Directly access type_arguments from ScriptPayload
            for type_arg in &inner.type_arguments {
                type_args.extend(extract_type_arguments_from_move_type(type_arg));
            }
        },
        PayloadType::MultisigPayload(inner) => {
            // Extract type arguments from nested transaction payload
            if let Some(nested_payload) = inner.transaction_payload.as_ref() {
                match nested_payload.payload.as_ref() {
                    Some(MultisigPayloadType::EntryFunctionPayload(nested_inner)) => {
                        // Extract type arguments from nested EntryFunctionPayload
                        for type_arg in &nested_inner.type_arguments {
                            type_args.extend(extract_type_arguments_from_move_type(type_arg));
                        }
                    },
                    _ => {
                        tracing::trace!(
                            "Skipping type argument extraction for unsupported nested payload type in MultisigPayload"
                        );
                    },
                }
            }
        },
        // Skip other payload types (WriteSetPayload, etc.)
        _ => {
            tracing::trace!(
                "Skipping type argument extraction for unsupported payload type: {:?}",
                payload.r#type()
            );
        },
    }

    type_args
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

    tracing::debug!(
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

async fn insert_question_taker_fee_withdrawal_events(
    conn: &mut AsyncPgConnection,
    events: Vec<QuestionTakerFeeWithdrawalEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(question_taker_fee_withdrawal_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_user_taker_fee_withdrawal_events(
    conn: &mut AsyncPgConnection,
    events: Vec<UserTakerFeeWithdrawalEvent>,
) -> Result<(), diesel::result::Error> {
    let chunks = events.chunks(MAX_EVENTS_PER_CHUNCK);
    for e in chunks {
        diesel::insert_into(user_taker_fee_withdrawal_events::table)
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

// New: batch inserters for added event families
async fn insert_dispute_events(
    conn: &mut AsyncPgConnection,
    events: Vec<DisputeRaisedEvent>,
) -> Result<(), diesel::result::Error> {
    for e in events.chunks(MAX_EVENTS_PER_CHUNCK) {
        diesel::insert_into(dispute_raised_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_dispute_resolved_events(
    conn: &mut AsyncPgConnection,
    events: Vec<DisputeResolvedSettlementEvent>,
) -> Result<(), diesel::result::Error> {
    for e in events.chunks(MAX_EVENTS_PER_CHUNCK) {
        diesel::insert_into(dispute_resolved_settlement_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_dispute_reset_events(
    conn: &mut AsyncPgConnection,
    events: Vec<DisputeResolvedResetEvent>,
) -> Result<(), diesel::result::Error> {
    for e in events.chunks(MAX_EVENTS_PER_CHUNCK) {
        diesel::insert_into(dispute_resolved_reset_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_fees_updated_events(
    conn: &mut AsyncPgConnection,
    events: Vec<DisputeFeeUpdatedEvent>,
) -> Result<(), diesel::result::Error> {
    for e in events.chunks(MAX_EVENTS_PER_CHUNCK) {
        diesel::insert_into(dispute_fee_updated_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_settlement_buffer_increment_updated_events(
    conn: &mut AsyncPgConnection,
    events: Vec<SettlementBufferIncrementUpdatedEvent>,
) -> Result<(), diesel::result::Error> {
    for e in events.chunks(MAX_EVENTS_PER_CHUNCK) {
        diesel::insert_into(settlement_buffer_increment_updated_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_funds_withdrawn_events(
    conn: &mut AsyncPgConnection,
    events: Vec<FundsWithdrawnEvent>,
) -> Result<(), diesel::result::Error> {
    for e in events.chunks(MAX_EVENTS_PER_CHUNCK) {
        diesel::insert_into(funds_withdrawn_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_question_creation_credits_purchased_events(
    conn: &mut AsyncPgConnection,
    events: Vec<QuestionCreationCreditsPurchasedEvent>,
) -> Result<(), diesel::result::Error> {
    for e in events.chunks(MAX_EVENTS_PER_CHUNCK) {
        diesel::insert_into(question_creation_credits_purchased_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_question_creation_credits_issued_events(
    conn: &mut AsyncPgConnection,
    events: Vec<QuestionCreationCreditsIssuedEvent>,
) -> Result<(), diesel::result::Error> {
    for e in events.chunks(MAX_EVENTS_PER_CHUNCK) {
        diesel::insert_into(question_creation_credits_issued_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_question_creation_credit_price_updated_events(
    conn: &mut AsyncPgConnection,
    events: Vec<QuestionCreationCreditPriceUpdatedEvent>,
) -> Result<(), diesel::result::Error> {
    for e in events.chunks(MAX_EVENTS_PER_CHUNCK) {
        diesel::insert_into(question_creation_credit_price_updated_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_liquidity_credits_purchased_events(
    conn: &mut AsyncPgConnection,
    events: Vec<LiquidityCreditsPurchasedEvent>,
) -> Result<(), diesel::result::Error> {
    for e in events.chunks(MAX_EVENTS_PER_CHUNCK) {
        diesel::insert_into(liquidity_credits_purchased_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_liquidity_credits_issued_events(
    conn: &mut AsyncPgConnection,
    events: Vec<LiquidityCreditsIssuedEvent>,
) -> Result<(), diesel::result::Error> {
    for e in events.chunks(MAX_EVENTS_PER_CHUNCK) {
        diesel::insert_into(liquidity_credits_issued_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_liquidity_credit_price_updated_events(
    conn: &mut AsyncPgConnection,
    events: Vec<LiquidityCreditPriceUpdatedEvent>,
) -> Result<(), diesel::result::Error> {
    for e in events.chunks(MAX_EVENTS_PER_CHUNCK) {
        diesel::insert_into(liquidity_credit_price_updated_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_role_assigned_events(
    conn: &mut AsyncPgConnection,
    events: Vec<RoleAssignedEvent>,
) -> Result<(), diesel::result::Error> {
    for e in events.chunks(MAX_EVENTS_PER_CHUNCK) {
        diesel::insert_into(role_assigned_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_role_revoked_events(
    conn: &mut AsyncPgConnection,
    events: Vec<RoleRevokedEvent>,
) -> Result<(), diesel::result::Error> {
    for e in events.chunks(MAX_EVENTS_PER_CHUNCK) {
        diesel::insert_into(role_revoked_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_deployer_ownership_transferred_events(
    conn: &mut AsyncPgConnection,
    events: Vec<DeployerOwnershipTransferredEvent>,
) -> Result<(), diesel::result::Error> {
    for e in events.chunks(MAX_EVENTS_PER_CHUNCK) {
        diesel::insert_into(deployer_ownership_transferred_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_package_publish_events(
    conn: &mut AsyncPgConnection,
    events: Vec<PackagePublishEvent>,
) -> Result<(), diesel::result::Error> {
    for e in events.chunks(MAX_EVENTS_PER_CHUNCK) {
        diesel::insert_into(package_publish_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_package_freeze_events(
    conn: &mut AsyncPgConnection,
    events: Vec<PackageFreezeEvent>,
) -> Result<(), diesel::result::Error> {
    for e in events.chunks(MAX_EVENTS_PER_CHUNCK) {
        diesel::insert_into(package_freeze_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_liquidity_credit_spent_events(
    conn: &mut AsyncPgConnection,
    events: Vec<LiquidityCreditSpentEvent>,
) -> Result<(), diesel::result::Error> {
    for e in events.chunks(MAX_EVENTS_PER_CHUNCK) {
        diesel::insert_into(liquidity_credit_spent_events::table)
            .values(e)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn insert_successful_dispute_reward_updated_events(
    conn: &mut AsyncPgConnection,
    events: Vec<SuccessfulDisputeRewardUpdatedEvent>,
) -> Result<(), diesel::result::Error> {
    for e in events.chunks(MAX_EVENTS_PER_CHUNCK) {
        diesel::insert_into(successful_dispute_reward_updated_events::table)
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
    contract_address: String,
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
        contract_address,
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
    contract_address: String,
) -> anyhow::Result<SplitEvent> {
    let emit_address = strip_hex_number(event.account_address.to_string())?;
    let user = strip_hex_number(opt_value_to_string(event.data.get("user"))?)?;
    let question_id = opt_value_to_big_decimal(event.data.get("question_id"))?;
    let amount = opt_value_to_big_decimal(event.data.get("amount"))?;

    let split_event = SplitEvent {
        txn_version,
        event_idx,
        emit_address,
        contract_address,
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
    contract_address: String,
) -> anyhow::Result<MergeEvent> {
    let emit_address = strip_hex_number(event.account_address.to_string())?;
    let user = strip_hex_number(opt_value_to_string(event.data.get("user"))?)?;
    let question_id = opt_value_to_big_decimal(event.data.get("question_id"))?;
    let amount = opt_value_to_big_decimal(event.data.get("amount"))?;

    let merge_event = MergeEvent {
        txn_version,
        event_idx,
        emit_address,
        contract_address,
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
    contract_address: String,
) -> anyhow::Result<SettlementEvent> {
    let emit_address = strip_hex_number(event.account_address.to_string())?;
    let question_id = opt_value_to_big_decimal(event.data.get("question_id"))?;
    let settlement_price = opt_value_to_big_decimal(event.data.get("settlement_price"))?;

    let settlement_event = SettlementEvent {
        txn_version,
        event_idx,
        emit_address,
        contract_address,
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
    contract_address: String,
    type_args: Option<Vec<String>>,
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
        contract_address,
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
        collateral_type: type_args
            .and_then(|args| args.get(0).cloned())
            .unwrap_or_else(|| "Unknown".to_string()),
    };

    Ok(question_creation_event)
}

fn event_data_to_metadata_update_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    contract_address: String,
) -> anyhow::Result<MetadataUpdateEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let metadata = opt_value_to_string(data.get("metadata"))?;

    Ok(MetadataUpdateEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        contract_address,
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
    contract_address: String,
) -> anyhow::Result<QuestionCreatorWhitelistEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    let question_creator = opt_value_to_string(data.get("question_creator"))?;
    let whitelisted = opt_value_to_bool(data.get("whitelisted"))?;

    Ok(QuestionCreatorWhitelistEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        contract_address,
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
    contract_address: String,
) -> anyhow::Result<QuestionSettlementResetEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;

    Ok(QuestionSettlementResetEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        contract_address,
        time,
        question_id,
    })
}

fn event_data_to_settlement_buffer_time_increased_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    contract_address: String,
) -> anyhow::Result<SettlementBufferTimeIncreasedEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let increment = opt_value_to_big_decimal(data.get("increment"))?;

    Ok(SettlementBufferTimeIncreasedEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        contract_address,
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
    contract_address: String,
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
        contract_address,
        collateral_type,
        time,
    })
}

fn event_data_to_question_created_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    contract_address: String,
) -> anyhow::Result<QuestionCreatedEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let yes_token_market_id = opt_value_to_big_decimal(data.get("yes_token_market_id"))?;
    let no_token_market_id = opt_value_to_big_decimal(data.get("no_token_market_id"))?;

    Ok(QuestionCreatedEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        contract_address,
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
    contract_address: String,
) -> anyhow::Result<DepositEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    let user = opt_value_to_string(data.get("user"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let _token = opt_value_to_bool(data.get("token"))?;
    let _amount = opt_value_to_big_decimal(data.get("amount"))?;

    Ok(DepositEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        contract_address,
        time,
        user,
        question_id,
        token: event.data.get("token").unwrap().as_bool().unwrap(),
        amount: event
            .data
            .get("amount")
            .unwrap()
            .as_str()
            .unwrap()
            .parse::<BigDecimal>()
            .unwrap(),
    })
}

fn event_data_to_withdraw_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    contract_address: String,
) -> anyhow::Result<WithdrawEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    let user = opt_value_to_string(data.get("user"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let token = opt_value_to_bool(data.get("token"))?;
    let amount = opt_value_to_big_decimal(data.get("amount"))?;

    Ok(WithdrawEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        contract_address,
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
    contract_address: String,
) -> anyhow::Result<RedemptionEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    let user = opt_value_to_string(data.get("user"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let yes_token_amount = opt_value_to_big_decimal(data.get("yes_token_amount"))?;
    let no_token_amount = opt_value_to_big_decimal(data.get("no_token_amount"))?;
    let redemption_amount = opt_value_to_big_decimal(data.get("redemption_amount"))?;

    Ok(RedemptionEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        contract_address,
        time,
        user,
        question_id,
        yes_token_amount,
        no_token_amount,
        redemption_amount,
    })
}

fn event_data_to_question_taker_fee_withdrawal_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    contract_address: String,
) -> anyhow::Result<QuestionTakerFeeWithdrawalEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    let integrator = opt_value_to_string(data.get("integrator"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let amount = opt_value_to_big_decimal(data.get("amount"))?;

    Ok(QuestionTakerFeeWithdrawalEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        contract_address,
        time,
        integrator,
        question_id,
        amount,
    })
}

fn event_data_to_user_taker_fee_withdrawal_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    contract_address: String,
) -> anyhow::Result<UserTakerFeeWithdrawalEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    let user = opt_value_to_string(data.get("user"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let amount = opt_value_to_big_decimal(data.get("amount"))?;

    Ok(UserTakerFeeWithdrawalEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        contract_address,
        time,
        user,
        question_id,
        amount,
    })
}

fn event_data_to_question_creator_credits_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    contract_address: String,
) -> anyhow::Result<QuestionCreatorCreditsEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    let question_creator = opt_value_to_string(data.get("question_creator"))?;
    let credits = opt_value_to_big_decimal(data.get("credits"))?;

    Ok(QuestionCreatorCreditsEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        contract_address,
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
    contract_address: String,
) -> anyhow::Result<QuestionCreatorBanStatusChangeEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    let question_creator = opt_value_to_string(data.get("question_creator"))?;
    let banned = opt_value_to_bool(data.get("banned"))?;

    Ok(QuestionCreatorBanStatusChangeEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        contract_address,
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
    contract_address: String,
) -> anyhow::Result<QuestionHoldbackParamsUpdateEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let holdback_params = opt_value_to_string(data.get("holdback_params"))?;

    Ok(QuestionHoldbackParamsUpdateEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        contract_address,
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
    contract_address: String,
) -> anyhow::Result<QuestionTakerFeesWithdrawnEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;

    Ok(QuestionTakerFeesWithdrawnEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        contract_address,
        time,
        question_id,
    })
}

fn event_data_to_question_holdback_release_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    contract_address: String,
) -> anyhow::Result<QuestionHoldbackReleaseEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;

    Ok(QuestionHoldbackReleaseEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        contract_address,
        time,
        question_id,
    })
}

fn event_data_to_question_protocol_fee_params_update_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    contract_address: String,
) -> anyhow::Result<QuestionProtocolFeeParamsUpdateEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let protocol_fee_params = opt_value_to_string(data.get("protocol_fee_params"))?;

    Ok(QuestionProtocolFeeParamsUpdateEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        contract_address,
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
    contract_address: String,
) -> anyhow::Result<QuestionCreatorFeeParamsUpdateEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let creator_fee_params = opt_value_to_string(data.get("creator_fee_params"))?;

    Ok(QuestionCreatorFeeParamsUpdateEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        contract_address,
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
    contract_address: String,
) -> anyhow::Result<QuestionProfitDiscountParamsUpdateEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let profit_discount_params = opt_value_to_string(data.get("profit_discount_params"))?;
    let profit_discount_tier_thresholds =
        opt_value_to_string(data.get("profit_discount_tier_thresholds"))?;

    Ok(QuestionProfitDiscountParamsUpdateEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        contract_address,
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
    contract_address: String,
) -> anyhow::Result<QuestionMakerVolumeDiscountParamsUpdateEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let maker_volume_discount_params =
        opt_value_to_string(data.get("maker_volume_discount_params"))?;
    let maker_volume_discount_tier_thresholds =
        opt_value_to_string(data.get("maker_volume_discount_tier_thresholds"))?;

    Ok(QuestionMakerVolumeDiscountParamsUpdateEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        contract_address,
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
    contract_address: String,
) -> anyhow::Result<FeesChargedEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let chargeable_amount = opt_value_to_big_decimal(data.get("chargeable_amount"))?;
    let protocol_fees = opt_value_to_big_decimal(data.get("protocol_fees"))?;
    let question_creator_fees = opt_value_to_big_decimal(data.get("question_creator_fees"))?;
    let holdback = opt_value_to_big_decimal(data.get("holdback"))?;

    Ok(FeesChargedEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        contract_address,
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
    contract_address: String,
) -> anyhow::Result<CreatorRewardWithdrawalEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    let question_creator = opt_value_to_string(data.get("question_creator"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;

    // Handle both 'amount_withdrawn' and 'amount_deposited' field names
    let amount_withdrawn =
        if let Ok(amount) = opt_value_to_big_decimal(data.get("amount_withdrawn")) {
            amount
        } else if let Ok(amount) = opt_value_to_big_decimal(data.get("amount_deposited")) {
            amount
        } else {
            return Err(anyhow!(
                "Neither 'amount_withdrawn' nor 'amount_deposited' field found"
            ));
        };

    let holdback = opt_value_to_bool(data.get("holdback"))?;

    Ok(CreatorRewardWithdrawalEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        contract_address,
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
    contract_address: String,
) -> anyhow::Result<ProtocolFeesWithdrawalEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let amount = opt_value_to_big_decimal(data.get("amount"))?;

    Ok(ProtocolFeesWithdrawalEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        contract_address,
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
    contract_address: String,
) -> anyhow::Result<HoldbackWithdrawalToProtocolEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    let question_id = opt_value_to_big_decimal(data.get("question_id"))?;
    let amount = opt_value_to_big_decimal(data.get("amount"))?;

    Ok(HoldbackWithdrawalToProtocolEvent {
        txn_version,
        event_idx,
        emit_address: event.account_address.clone(),
        contract_address,
        time,
        question_id,
        amount,
    })
}

// New helper constructors for added event families
fn event_data_to_dispute_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    contract_address: String,
) -> anyhow::Result<DisputeRaisedEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    Ok(DisputeRaisedEvent {
        txn_version,
        event_idx,
        contract_address,
        time,
        question_id: opt_value_to_big_decimal(data.get("question_id"))?,
        disputer: opt_value_to_string(data.get("disputer"))?,
    })
}

fn event_data_to_dispute_resolved_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    contract_address: String,
) -> anyhow::Result<DisputeResolvedSettlementEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    Ok(DisputeResolvedSettlementEvent {
        txn_version,
        event_idx,
        contract_address,
        time,
        question_id: opt_value_to_big_decimal(data.get("question_id"))?,
        settlement_price: opt_value_to_big_decimal(data.get("settlement_price"))?,
        disputer: opt_value_to_string(data.get("disputer"))?,
        rewarded: opt_value_to_bool(data.get("rewarded"))?,
    })
}

fn event_data_to_dispute_reset_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    contract_address: String,
) -> anyhow::Result<DisputeResolvedResetEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    Ok(DisputeResolvedResetEvent {
        txn_version,
        event_idx,
        contract_address,
        time,
        question_id: opt_value_to_big_decimal(data.get("question_id"))?,
        disputer: opt_value_to_string(data.get("disputer"))?,
        rewarded: opt_value_to_bool(data.get("rewarded"))?,
    })
}

fn event_data_to_fees_updated_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    contract_address: String,
) -> anyhow::Result<DisputeFeeUpdatedEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    Ok(DisputeFeeUpdatedEvent {
        txn_version,
        event_idx,
        contract_address,
        time,
        old_fee: opt_value_to_big_decimal(data.get("old_fee"))?,
        new_fee: opt_value_to_big_decimal(data.get("new_fee"))?,
    })
}

fn event_data_to_settlement_buffer_increment_updated_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    contract_address: String,
) -> anyhow::Result<SettlementBufferIncrementUpdatedEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    Ok(SettlementBufferIncrementUpdatedEvent {
        txn_version,
        event_idx,
        contract_address,
        time,
        old_settlement_buffer_increment: opt_value_to_big_decimal(
            data.get("old_settlement_buffer_increment"),
        )?,
        new_settlement_buffer_increment: opt_value_to_big_decimal(
            data.get("new_settlement_buffer_increment"),
        )?,
    })
}

fn event_data_to_funds_withdrawn_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    contract_address: String,
) -> anyhow::Result<FundsWithdrawnEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    Ok(FundsWithdrawnEvent {
        txn_version,
        event_idx,
        contract_address,
        time,
        amount: opt_value_to_big_decimal(data.get("amount"))?,
        destination: opt_value_to_string(data.get("destination"))?,
    })
}

fn event_data_to_question_creation_credits_purchased_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    contract_address: String,
) -> anyhow::Result<QuestionCreationCreditsPurchasedEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    Ok(QuestionCreationCreditsPurchasedEvent {
        txn_version,
        event_idx,
        contract_address,
        time,
        buyer: opt_value_to_string(data.get("buyer"))?,
        payment_amount: opt_value_to_big_decimal(data.get("payment_amount"))?,
        credits_issued: opt_value_to_big_decimal(data.get("credits_issued"))?,
    })
}

fn event_data_to_question_creation_credits_issued_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    contract_address: String,
) -> anyhow::Result<QuestionCreationCreditsIssuedEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    Ok(QuestionCreationCreditsIssuedEvent {
        txn_version,
        event_idx,
        contract_address,
        time,
        buyer: opt_value_to_string(data.get("buyer"))?,
        credits_issued: opt_value_to_big_decimal(data.get("credits_issued"))?,
    })
}

fn event_data_to_question_creation_credit_price_updated_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    contract_address: String,
) -> anyhow::Result<QuestionCreationCreditPriceUpdatedEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    Ok(QuestionCreationCreditPriceUpdatedEvent {
        txn_version,
        event_idx,
        contract_address,
        time,
        old_price: opt_value_to_big_decimal(data.get("old_price"))?,
        new_price: opt_value_to_big_decimal(data.get("new_price"))?,
    })
}

fn event_data_to_liquidity_credits_purchased_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    contract_address: String,
) -> anyhow::Result<LiquidityCreditsPurchasedEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    Ok(LiquidityCreditsPurchasedEvent {
        txn_version,
        event_idx,
        contract_address,
        time,
        buyer: opt_value_to_string(data.get("buyer"))?,
        payment_amount: opt_value_to_big_decimal(data.get("payment_amount"))?,
        credits_issued: opt_value_to_big_decimal(data.get("credits_issued"))?,
    })
}

fn event_data_to_liquidity_credits_issued_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    contract_address: String,
) -> anyhow::Result<LiquidityCreditsIssuedEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    Ok(LiquidityCreditsIssuedEvent {
        txn_version,
        event_idx,
        contract_address,
        time,
        buyer: opt_value_to_string(data.get("buyer"))?,
        credits_issued: opt_value_to_big_decimal(data.get("credits_issued"))?,
    })
}

fn event_data_to_liquidity_credit_price_updated_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    contract_address: String,
) -> anyhow::Result<LiquidityCreditPriceUpdatedEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    Ok(LiquidityCreditPriceUpdatedEvent {
        txn_version,
        event_idx,
        contract_address,
        time,
        old_price: opt_value_to_big_decimal(data.get("old_price"))?,
        new_price: opt_value_to_big_decimal(data.get("new_price"))?,
    })
}

fn event_data_to_role_assigned_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    contract_address: String,
) -> anyhow::Result<RoleAssignedEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    Ok(RoleAssignedEvent {
        txn_version,
        event_idx,
        contract_address,
        time,
        account: opt_value_to_string(data.get("account"))?,
        role_id: opt_value_to_i16(data.get("role_id"))?,
    })
}

fn event_data_to_role_revoked_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    contract_address: String,
) -> anyhow::Result<RoleRevokedEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    Ok(RoleRevokedEvent {
        txn_version,
        event_idx,
        contract_address,
        time,
        account: opt_value_to_string(data.get("account"))?,
        role_id: opt_value_to_i16(data.get("role_id"))?,
    })
}

fn event_data_to_deployer_ownership_transferred_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    contract_address: String,
) -> anyhow::Result<DeployerOwnershipTransferredEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    Ok(DeployerOwnershipTransferredEvent {
        txn_version,
        event_idx,
        contract_address,
        time,
        new_owner: opt_value_to_string(data.get("new_owner"))?,
    })
}

fn event_data_to_package_publish_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    contract_address: String,
) -> anyhow::Result<PackagePublishEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    Ok(PackagePublishEvent {
        txn_version,
        event_idx,
        contract_address,
        time,
        object_address: opt_value_to_string(data.get("object_address"))?,
    })
}

fn event_data_to_package_freeze_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    contract_address: String,
) -> anyhow::Result<PackageFreezeEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    Ok(PackageFreezeEvent {
        txn_version,
        event_idx,
        contract_address,
        time,
        object_address: opt_value_to_string(data.get("object_address"))?,
    })
}

fn event_data_to_liquidity_credit_spent_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    contract_address: String,
) -> anyhow::Result<LiquidityCreditSpentEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    Ok(LiquidityCreditSpentEvent {
        txn_version,
        event_idx,
        contract_address,
        time,
        spender: opt_value_to_string(data.get("spender"))?,
        question_id: opt_value_to_big_decimal(data.get("question_id"))?,
    })
}

fn event_data_to_successful_dispute_reward_updated_event(
    event: &EventModel,
    txn_version: BigDecimal,
    event_idx: BigDecimal,
    time: DateTime<Utc>,
    contract_address: String,
) -> anyhow::Result<SuccessfulDisputeRewardUpdatedEvent> {
    let data = event
        .data
        .as_object()
        .ok_or(anyhow!("data is not an object"))?;
    Ok(SuccessfulDisputeRewardUpdatedEvent {
        txn_version,
        event_idx,
        contract_address,
        time,
        old_successful_dispute_reward: opt_value_to_big_decimal(
            data.get("old_successful_dispute_reward"),
        )?,
        new_successful_dispute_reward: opt_value_to_big_decimal(
            data.get("new_successful_dispute_reward"),
        )?,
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
        let prediction_market_deployer_controller_address = strip_hex_number(
            self.config
                .prediction_market_deployer_controller_address
                .clone(),
        )?;
        let market_accounts_type_string = format!("{econia_address}::user::MarketAccounts");
        let market_account_type_string = format!("{econia_address}::user::MarketAccount");

        // Process multiple prediction market addresses
        let prediction_market_addresses: Vec<String> = self
            .config
            .prediction_market_addresses
            .iter()
            .map(|addr| strip_hex_number(addr.clone()))
            .collect::<anyhow::Result<Vec<String>>>()?;

        // Process multiple prediction market deployer addresses
        let prediction_market_deployer_addresses: Vec<String> = self
            .config
            .prediction_market_deployer_addresses
            .iter()
            .map(|addr| strip_hex_number(addr.clone()))
            .collect::<anyhow::Result<Vec<String>>>()?;

        let underwriter_ids: Vec<BigDecimal> = self
            .config
            .underwriter_ids
            .iter()
            .cloned()
            .collect();
        let custodian_ids: Vec<BigDecimal> = self
            .config
            .custodian_ids
            .iter()
            .cloned()
            .collect();

        let dispute_handler_addresses: Vec<String> = self
            .config
            .dispute_handler_addresses
            .iter()
            .map(|addr| strip_hex_number(addr.clone()))
            .collect::<anyhow::Result<Vec<String>>>()?;

        let question_creation_credit_dispenser_addresses: Vec<String> = self
            .config
            .question_creation_credit_dispenser_addresses
            .iter()
            .map(|addr| strip_hex_number(addr.clone()))
            .collect::<anyhow::Result<Vec<String>>>()?;
        let liquidity_credit_dispenser_addresses: Vec<String> = self
            .config
            .liquidity_credit_dispenser_addresses
            .iter()
            .map(|addr| strip_hex_number(addr.clone()))
            .collect::<anyhow::Result<Vec<String>>>()?;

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
        let mut question_taker_fee_withdrawal_events = vec![];
        let mut user_taker_fee_withdrawal_events = vec![];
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

        // New: dispute handler
        let mut dispute_raised_events = vec![];
        let mut dispute_resolved_settlement_events = vec![];
        let mut dispute_resolved_reset_events = vec![];
        let mut dispute_fee_updated_events = vec![];
        let mut successful_dispute_reward_updated_events = vec![];
        let mut settlement_buffer_increment_updated_events = vec![];
        let mut funds_withdrawn_events = vec![];

        // New: question creation credit dispenser
        let mut question_creation_credits_purchased_events = vec![];
        let mut question_creation_credits_issued_events = vec![];
        let mut question_creation_credit_price_updated_events = vec![];

        // New: liquidity credit dispenser
        let mut liquidity_credits_purchased_events = vec![];
        let mut liquidity_credit_spent_events = vec![];
        let mut liquidity_credits_issued_events = vec![];
        let mut liquidity_credit_price_updated_events = vec![];

        // New: deployer controller
        let mut role_assigned_events = vec![];
        let mut role_revoked_events = vec![];
        let mut deployer_ownership_transferred_events = vec![];
        let mut package_publish_events = vec![];
        let mut package_freeze_events = vec![];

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

            // Extract type arguments from transaction payload
            let transaction_type_args: Option<Vec<String>> =
                if let TxnData::User(user_txn) = txn_data {
                    user_txn
                        .request
                        .as_ref()
                        .and_then(|request| request.payload.as_ref())
                        .map(|payload| extract_type_arguments_from_payload(payload, txn_version))
                        .filter(|type_args| !type_args.is_empty())
                } else {
                    None
                };

            tracing::debug!(
                "Processing transaction {}/{}: version={}, block_height={}, events={}",
                txn_index + 1,
                user_transactions.len(),
                txn_version,
                block_height,
                events.len(),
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

                tracing::debug!(
                    "Processing event {}/{}: type={}, address={}, data={:?}",
                    index + 1,
                    events.len(),
                    event_type,
                    address,
                    event.data
                );

                // First switch on addresses
                if address == econia_address {
                    // Econia events - switch on modules
                    if tail.starts_with("user::") {
                        // User module events
                        if tail == "user::CancelOrderEvent" {
                            let event_custodian_id =
                                opt_value_to_big_decimal(event.data.get("custodian_id"))?;
                            if !custodian_ids.contains(&event_custodian_id) {
                                tracing::trace!(
                                    "Skipping cancel order event: custodian_id mismatch (expected={:?}, got={})",
                                    custodian_ids,
                                    event_custodian_id
                                );
                                continue;
                            }
                            cancel_order_events.push(event_data_to_cancel_order_event(
                                event,
                                txn_version,
                                event_idx,
                                time,
                                event_custodian_id,
                            )?);
                        } else if tail == "user::ChangeOrderSizeEvent" {
                            let event_custodian_id =
                                opt_value_to_big_decimal(event.data.get("custodian_id"))?;
                            if !custodian_ids.contains(&event_custodian_id) {
                                tracing::trace!(
                                    "Skipping change order size event: custodian_id mismatch (expected={:?}, got={})",
                                    custodian_ids,
                                    event_custodian_id
                                );
                                continue;
                            }
                            change_order_size_events.push(event_data_to_change_order_size_event(
                                event,
                                txn_version,
                                event_idx,
                                time,
                                event_custodian_id,
                            )?);
                        } else if tail == "user::FillEvent" {
                            let maker_custodian_id =
                                opt_value_to_big_decimal(event.data.get("maker_custodian_id"))?;
                            let taker_custodian_id =
                                opt_value_to_big_decimal(event.data.get("taker_custodian_id"))?;
                            if !custodian_ids.contains(&maker_custodian_id)
                                || !custodian_ids.contains(&taker_custodian_id)
                            {
                                tracing::trace!(
                                    "Skipping fill event: custodian_id mismatch (maker={}, taker={}, expected={:?})",
                                    maker_custodian_id,
                                    taker_custodian_id,
                                    custodian_ids
                                );
                                continue;
                            }
                            fill_events.push(event_data_to_fill_event(
                                event,
                                txn_version,
                                event_idx,
                                time,
                                maker_custodian_id,
                            )?);
                        } else if tail == "user::PlaceLimitOrderEvent" {
                            let event_custodian_id =
                                opt_value_to_big_decimal(event.data.get("custodian_id"))?;
                            if !custodian_ids.contains(&event_custodian_id) {
                                tracing::trace!(
                                    "Skipping place limit order event: custodian_id mismatch (expected={:?}, got={})",
                                    custodian_ids,
                                    event_custodian_id
                                );
                                continue;
                            }
                            place_limit_order_events.push(event_data_to_place_limit_order_event(
                                event,
                                txn_version,
                                event_idx,
                                time,
                                event_custodian_id,
                            )?);
                        } else if tail == "user::PlaceMarketOrderEvent" {
                            let event_custodian_id =
                                opt_value_to_big_decimal(event.data.get("custodian_id"))?;
                            if !custodian_ids.contains(&event_custodian_id) {
                                tracing::trace!(
                                    "Skipping place market order event: custodian_id mismatch (expected={:?}, got={})",
                                    custodian_ids,
                                    event_custodian_id
                                );
                                continue;
                            }
                            place_market_order_events.push(event_data_to_place_market_order_event(
                                event,
                                txn_version,
                                event_idx,
                                time,
                                event_custodian_id,
                            )?);
                        }
                    } else if tail.starts_with("registry::") {
                        // Registry module events
                        if tail == "registry::MarketRegistrationEvent" {
                            let event_underwriter_id =
                                opt_value_to_big_decimal(event.data.get("underwriter_id"))?;
                            if !underwriter_ids.contains(&event_underwriter_id) {
                                tracing::trace!(
                                    "Skipping market registration event: underwriter_id mismatch (expected={:?}, got={})",
                                    underwriter_ids,
                                    event_underwriter_id
                                );
                                continue;
                            }
                            market_registration_events.push(
                                event_data_to_market_registration_event(
                                    event,
                                    txn_version,
                                    event_idx,
                                    time,
                                    event_underwriter_id,
                                )?,
                            );
                        } else if tail == "registry::RecognizedMarketEvent" {
                            let event_underwriter_id =
                                opt_value_to_big_decimal(event.data.get("underwriter_id"))?;
                            if !underwriter_ids.contains(&event_underwriter_id) {
                                tracing::trace!(
                                    "Skipping recognized market event: underwriter_id mismatch (expected={:?}, got={})",
                                    underwriter_ids,
                                    event_underwriter_id
                                );
                                continue;
                            }
                            recognized_market_events.push(event_data_to_recognized_market_event(
                                event,
                                txn_version,
                                event_idx,
                                time,
                                event_underwriter_id,
                            )?);
                        }
                    } /*  else if tail.starts_with("market::") {
                          // Market module events
                          if tail == "market::PlaceSwapOrderEvent" {
                              place_swap_order_events.push(event_data_to_place_swap_order_event(
                                  event,
                                  txn_version,
                                  event_idx,
                                  time,
                              )?);
                          }
                      } */
                } else if prediction_market_deployer_controller_address == address {
                    // Prediction market deployer controller events - switch on modules
                    if tail.starts_with("controller::") {
                        let data = event
                            .data
                            .as_object()
                            .ok_or(anyhow!("data is not an object"))?;
                        if tail == "controller::RoleAssignedEvent" {
                            role_assigned_events.push(event_data_to_role_assigned_event(
                                event,
                                txn_version.clone(),
                                event_idx.clone(),
                                time,
                                address.clone(),
                            )?);
                        } else if tail == "controller::RoleRevokedEvent" {
                            role_revoked_events.push(event_data_to_role_revoked_event(
                                event,
                                txn_version.clone(),
                                event_idx.clone(),
                                time,
                                address.clone(),
                            )?);
                        } else if tail == "controller::DeployerOwnershipTransferredEvent" {
                            deployer_ownership_transferred_events.push(
                                event_data_to_deployer_ownership_transferred_event(
                                    event,
                                    txn_version.clone(),
                                    event_idx.clone(),
                                    time,
                                    address.clone(),
                                )?,
                            );
                        }
                    } else if tail.starts_with("package_manager::") {
                        let data = event
                            .data
                            .as_object()
                            .ok_or(anyhow!("data is not an object"))?;
                        if tail == "package_manager::Publish" {
                            package_publish_events.push(event_data_to_package_publish_event(
                                event,
                                txn_version.clone(),
                                event_idx.clone(),
                                time,
                                address.clone(),
                            )?);
                        } else if tail == "package_manager::Freeze" {
                            package_freeze_events.push(event_data_to_package_freeze_event(
                                event,
                                txn_version.clone(),
                                event_idx.clone(),
                                time,
                                address.clone(),
                            )?);
                        }
                    }
                } else if prediction_market_addresses.contains(&address) {
                    // Prediction market events - switch on modules
                    if tail.starts_with("registry::") {
                        if tail == "registry::QuestionCreatorWhitelistEvent" {
                            question_creator_whitelist_events.push(
                                event_data_to_question_creator_whitelist_event(
                                    event,
                                    txn_version,
                                    event_idx,
                                    time,
                                    address.clone(),
                                )?,
                            );
                        }
                    } else if tail.starts_with("ctf::") {
                        if tail == "ctf::QuestionSettlementEvent" {
                            settlement_events.push(event_data_to_settlement_event(
                                event,
                                txn_version,
                                event_idx,
                                time,
                                address.clone(),
                            )?);
                        } else if tail == "ctf::QuestionSettlementResetEvent" {
                            question_settlement_reset_events.push(
                                event_data_to_question_settlement_reset_event(
                                    event,
                                    txn_version,
                                    event_idx,
                                    time,
                                    address.clone(),
                                )?,
                            );
                        } else if tail == "ctf::SettlementBufferTimeIncreasedEvent" {
                            settlement_buffer_time_increased_events.push(
                                event_data_to_settlement_buffer_time_increased_event(
                                    event,
                                    txn_version,
                                    event_idx,
                                    time,
                                    address.clone(),
                                )?,
                            );
                        }
                    } else if tail.starts_with("ctf_market_adapter::") {
                        if tail == "ctf_market_adapter::CollateralTypeRegisteredEvent" {
                            collateral_type_registered_events.push(
                                event_data_to_collateral_type_registered_event(
                                    event,
                                    txn_version,
                                    event_idx,
                                    time,
                                    address.clone(),
                                )?,
                            );
                        } else if tail == "ctf_market_adapter::QuestionCreatedEvent" {
                            question_created_events.push(event_data_to_question_created_event(
                                event,
                                txn_version,
                                event_idx,
                                time,
                                address.clone(),
                            )?);
                        } else if tail == "ctf_market_adapter::DepositEvent" {
                            deposit_events.push(event_data_to_deposit_event(
                                event,
                                txn_version,
                                event_idx,
                                time,
                                address.clone(),
                            )?);
                        } else if tail == "ctf_market_adapter::WithdrawEvent" {
                            withdraw_events.push(event_data_to_withdraw_event(
                                event,
                                txn_version,
                                event_idx,
                                time,
                                address.clone(),
                            )?);
                        } else if tail == "ctf_market_adapter::FillEvent" {
                            taker_fill_events.push(event_data_to_taker_fill_event(
                                event,
                                txn_version,
                                event_idx,
                                time,
                                address.clone(),
                            )?);
                        } else if tail == "ctf_market_adapter::SplitEvent" {
                            split_events.push(event_data_to_split_event(
                                event,
                                txn_version,
                                event_idx,
                                time,
                                address.clone(),
                            )?);
                        } else if tail == "ctf_market_adapter::MergeEvent" {
                            merge_events.push(event_data_to_merge_event(
                                event,
                                txn_version,
                                event_idx,
                                time,
                                address.clone(),
                            )?);
                        } else if tail == "ctf_market_adapter::RedemptionEvent" {
                            redemption_events.push(event_data_to_redemption_event(
                                event,
                                txn_version,
                                event_idx,
                                time,
                                address.clone(),
                            )?);
                        } else if tail == "ctf_market_adapter::TakerFeeWithdrawalEvent" {
                            question_taker_fee_withdrawal_events.push(
                                event_data_to_question_taker_fee_withdrawal_event(
                                    event,
                                    txn_version,
                                    event_idx,
                                    time,
                                    address.clone(),
                                )?,
                            );
                        }
                    }
                } else if prediction_market_deployer_addresses.contains(&address) {
                    // Prediction market deployer events - switch on modules
                    if tail.starts_with("creator::") {
                        if tail == "creator::QuestionCreatorCreditsEvent" {
                            question_creator_credits_events.push(
                                event_data_to_question_creator_credits_event(
                                    event,
                                    txn_version,
                                    event_idx,
                                    time,
                                    address.clone(),
                                )?,
                            );
                        } else if tail == "creator::QuestionCreatorBanStatusChangeEvent" {
                            question_creator_ban_status_change_events.push(
                                event_data_to_question_creator_ban_status_change_event(
                                    event,
                                    txn_version,
                                    event_idx,
                                    time,
                                    address.clone(),
                                )?,
                            );
                        }
                    } else if tail.starts_with("registry::") {
                        if tail == "registry::QuestionMetadataUpdateEvent" {
                            metadata_update_events.push(event_data_to_metadata_update_event(
                                event,
                                txn_version,
                                event_idx,
                                time,
                                address.clone(),
                            )?);
                        } else if tail == "registry::QuestionHoldbackParamsUpdateEvent" {
                            question_holdback_params_update_events.push(
                                event_data_to_question_holdback_params_update_event(
                                    event,
                                    txn_version,
                                    event_idx,
                                    time,
                                    address.clone(),
                                )?,
                            );
                        } else if tail == "registry::QuestionTakerFeesWithdrawnEvent" {
                            question_taker_fees_withdrawn_events.push(
                                event_data_to_question_taker_fees_withdrawn_event(
                                    event,
                                    txn_version,
                                    event_idx,
                                    time,
                                    address.clone(),
                                )?,
                            );
                        } else if tail == "registry::QuestionHoldbackReleaseEvent" {
                            question_holdback_release_events.push(
                                event_data_to_question_holdback_release_event(
                                    event,
                                    txn_version,
                                    event_idx,
                                    time,
                                    address.clone(),
                                )?,
                            );
                        } else if tail == "registry::QuestionProtocolFeeParamsUpdateEvent" {
                            question_protocol_fee_params_update_events.push(
                                event_data_to_question_protocol_fee_params_update_event(
                                    event,
                                    txn_version,
                                    event_idx,
                                    time,
                                    address.clone(),
                                )?,
                            );
                        } else if tail == "registry::QuestionCreatorFeeParamsUpdateEvent" {
                            question_creator_fee_params_update_events.push(
                                event_data_to_question_creator_fee_params_update_event(
                                    event,
                                    txn_version,
                                    event_idx,
                                    time,
                                    address.clone(),
                                )?,
                            );
                        } else if tail == "registry::QuestionProfitDiscountParamsUpdateEvent" {
                            question_profit_discount_params_update_events.push(
                                event_data_to_question_profit_discount_params_update_event(
                                    event,
                                    txn_version,
                                    event_idx,
                                    time,
                                    address.clone(),
                                )?,
                            );
                        } else if tail == "registry::QuestionMakerVolumeDiscountParamsUpdateEvent" {
                            question_maker_volume_discount_params_update_events.push(
                                event_data_to_question_maker_volume_discount_params_update_event(
                                    event,
                                    txn_version,
                                    event_idx,
                                    time,
                                    address.clone(),
                                )?,
                            );
                        }
                    } else if tail.starts_with("connector::") {
                        if tail == "connector::CollateralTypeRegisteredEvent" {
                            collateral_type_registered_events.push(
                                event_data_to_collateral_type_registered_event(
                                    event,
                                    txn_version,
                                    event_idx,
                                    time,
                                    address.clone(),
                                )?,
                            );
                        } else if tail == "connector::QuestionCreationEvent" {
                            question_creation_events.push(event_data_to_question_creation_event(
                                event,
                                txn_version,
                                event_idx,
                                time,
                                address.clone(),
                                transaction_type_args.clone(),
                            )?);
                        } else if tail == "connector::TakerFeeWithdrawalEvent" {
                            user_taker_fee_withdrawal_events.push(
                                event_data_to_user_taker_fee_withdrawal_event(
                                    event,
                                    txn_version,
                                    event_idx,
                                    time,
                                    address.clone(),
                                )?,
                            );
                        }
                    } else if tail.starts_with("fees::") {
                        if tail == "fees::FeesChargedEvent" {
                            fees_charged_events.push(event_data_to_fees_charged_event(
                                event,
                                txn_version,
                                event_idx,
                                time,
                                address.clone(),
                            )?);
                        } else if tail == "fees::CreatorRewardWithdrawalEvent" {
                            creator_reward_withdrawal_events.push(
                                event_data_to_creator_reward_withdrawal_event(
                                    event,
                                    txn_version,
                                    event_idx,
                                    time,
                                    address.clone(),
                                )?,
                            );
                        } else if tail == "fees::ProtocolFeesWithdrawalEvent" {
                            protocol_fees_withdrawal_events.push(
                                event_data_to_protocol_fees_withdrawal_event(
                                    event,
                                    txn_version,
                                    event_idx,
                                    time,
                                    address.clone(),
                                )?,
                            );
                        } else if tail == "fees::HoldbackWithdrawalToProtocolEvent" {
                            holdback_withdrawal_to_protocol_events.push(
                                event_data_to_holdback_withdrawal_to_protocol_event(
                                    event,
                                    txn_version,
                                    event_idx,
                                    time,
                                    address.clone(),
                                )?,
                            );
                        }
                    }
                } else if dispute_handler_addresses.contains(&address) {
                    // Dispute handler events - switch on modules
                    if tail.starts_with("dispute_handler::") {
                        if tail == "dispute_handler::DisputeRaisedEvent" {
                            dispute_raised_events.push(event_data_to_dispute_event(
                                event,
                                txn_version.clone(),
                                event_idx.clone(),
                                time,
                                address.clone(),
                            )?);
                        } else if tail == "dispute_handler::DisputeResolvedSettlementEvent" {
                            dispute_resolved_settlement_events.push(
                                event_data_to_dispute_resolved_event(
                                    event,
                                    txn_version.clone(),
                                    event_idx.clone(),
                                    time,
                                    address.clone(),
                                )?,
                            );
                        } else if tail == "dispute_handler::DisputeResolvedResetEvent" {
                            dispute_resolved_reset_events.push(event_data_to_dispute_reset_event(
                                event,
                                txn_version.clone(),
                                event_idx.clone(),
                                time,
                                address.clone(),
                            )?);
                        } else if tail == "dispute_handler::DisputeFeeUpdatedEvent" {
                            dispute_fee_updated_events.push(event_data_to_fees_updated_event(
                                event,
                                txn_version.clone(),
                                event_idx.clone(),
                                time,
                                address.clone(),
                            )?);
                        } else if tail == "dispute_handler::SettlementBufferIncrementUpdatedEvent" {
                            settlement_buffer_increment_updated_events.push(
                                event_data_to_settlement_buffer_increment_updated_event(
                                    event,
                                    txn_version.clone(),
                                    event_idx.clone(),
                                    time,
                                    address.clone(),
                                )?,
                            );
                        } else if tail == "dispute_handler::FundsWithdrawnEvent" {
                            funds_withdrawn_events.push(event_data_to_funds_withdrawn_event(
                                event,
                                txn_version.clone(),
                                event_idx.clone(),
                                time,
                                address.clone(),
                            )?);
                        } else if tail == "dispute_handler::SuccessfulDisputeRewardUpdatedEvent" {
                            successful_dispute_reward_updated_events.push(
                                event_data_to_successful_dispute_reward_updated_event(
                                    event,
                                    txn_version.clone(),
                                    event_idx.clone(),
                                    time,
                                    address.clone(),
                                )?,
                            );
                        }
                    }
                } else if question_creation_credit_dispenser_addresses.contains(&address) {
                    // Credit dispenser events - switch on modules
                    if tail.starts_with("credits_dispenser::") {
                        if tail == "credits_dispenser::CreditsPurchasedEvent" {
                            question_creation_credits_purchased_events.push(
                                event_data_to_question_creation_credits_purchased_event(
                                    event,
                                    txn_version.clone(),
                                    event_idx.clone(),
                                    time,
                                    address.clone(),
                                )?,
                            );
                        } else if tail == "credits_dispenser::CreditsIssuedEvent" {
                            question_creation_credits_issued_events.push(
                                event_data_to_question_creation_credits_issued_event(
                                    event,
                                    txn_version.clone(),
                                    event_idx.clone(),
                                    time,
                                    address.clone(),
                                )?,
                            );
                        } else if tail == "credits_dispenser::PriceUpdatedEvent" {
                            question_creation_credit_price_updated_events.push(
                                event_data_to_question_creation_credit_price_updated_event(
                                    event,
                                    txn_version.clone(),
                                    event_idx.clone(),
                                    time,
                                    address.clone(),
                                )?,
                            );
                        }
                    }
                } else if liquidity_credit_dispenser_addresses.contains(&address) {
                    // Credit dispenser events - switch on modules
                    if tail.starts_with("credits_dispenser::") {
                        if tail == "credits_dispenser::CreditsPurchasedEvent" {
                            liquidity_credits_purchased_events.push(
                                event_data_to_liquidity_credits_purchased_event(
                                    event,
                                    txn_version.clone(),
                                    event_idx.clone(),
                                    time,
                                    address.clone(),
                                )?,
                            );
                        } else if tail == "credits_dispenser::CreditsIssuedEvent" {
                            liquidity_credits_issued_events.push(
                                event_data_to_liquidity_credits_issued_event(
                                    event,
                                    txn_version.clone(),
                                    event_idx.clone(),
                                    time,
                                    address.clone(),
                                )?,
                            );
                        } else if tail == "credits_dispenser::PriceUpdatedEvent" {
                            liquidity_credit_price_updated_events.push(
                                event_data_to_liquidity_credit_price_updated_event(
                                    event,
                                    txn_version.clone(),
                                    event_idx.clone(),
                                    time,
                                    address.clone(),
                                )?,
                            );
                        } else if tail == "credits_dispenser::CreditSpentEvent" {
                            liquidity_credit_spent_events.push(
                                event_data_to_liquidity_credit_spent_event(
                                    event,
                                    txn_version.clone(),
                                    event_idx.clone(),
                                    time,
                                    address.clone(),
                                )?,
                            );
                        }
                    }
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
                            let custodian_id = (market_account_id & HI_64) as u64;
                            if !custodian_ids.contains(&BigDecimal::from(custodian_id)) {
                                tracing::trace!(
                                    "Skipping balance update: custodian_id mismatch (expected={:?}, got={})",
                                    custodian_ids,
                                    custodian_id
                                );
                                continue;
                            }
                            let data: serde_json::Value = serde_json::from_str(&table_data.value)
                                .expect("Failed to parse MarketAccount");
                            balance_updates.push(BalanceUpdate {
                                txn_version: txn_version.into(),
                                handle: strip_hex_number(write.handle.to_string())?,
                                market_id: ((market_account_id >> SHIFT_MARKET_ID) as u64).into(),
                                custodian_id: custodian_id.into(),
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
            "Event processing summary: processed={}, skipped={}, balance_updates={}, cancel_orders={}, change_orders={}, fills={}, market_accounts={}, market_registrations={}, limit_orders={}, market_orders={}, swap_orders={}, recognized_markets={}, taker_fills={}, splits={}, merges={}, settlements={}, question_creations={}, metadata_updates={}, question_creator_whitelists={}, question_settlement_resets={}, settlement_buffer_time_increased={}, collateral_type_registered={}, question_created={}, deposits={}, withdraws={}, redemptions={}, question_taker_fee_withdrawals={}, user_taker_fee_withdrawals={}, question_creator_credits={}, question_creator_ban_status_changes={}, question_holdback_params_updates={}, question_taker_fees_withdrawn={}, question_holdback_releases={}, question_protocol_fee_params_updates={}, question_creator_fee_params_updates={}, question_profit_discount_params_updates={}, question_maker_volume_discount_params_updates={}, fees_charged={}, creator_reward_withdrawals={}, protocol_fees_withdrawals={}, holdback_withdrawal_to_protocol={}",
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
            question_taker_fee_withdrawal_events.len(),
            user_taker_fee_withdrawal_events.len(),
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

            // New prediction market event vector clones
            let question_creator_whitelist_events = question_creator_whitelist_events.clone();
            let question_settlement_reset_events = question_settlement_reset_events.clone();
            let settlement_buffer_time_increased_events =
                settlement_buffer_time_increased_events.clone();
            let collateral_type_registered_events = collateral_type_registered_events.clone();
            let question_created_events = question_created_events.clone();
            let deposit_events = deposit_events.clone();
            let withdraw_events = withdraw_events.clone();
            let redemption_events = redemption_events.clone();
            let question_taker_fee_withdrawal_events = question_taker_fee_withdrawal_events.clone();
            let user_taker_fee_withdrawal_events = user_taker_fee_withdrawal_events.clone();
            let question_creator_credits_events = question_creator_credits_events.clone();
            let question_creator_ban_status_change_events =
                question_creator_ban_status_change_events.clone();
            let question_holdback_params_update_events =
                question_holdback_params_update_events.clone();
            let question_taker_fees_withdrawn_events = question_taker_fees_withdrawn_events.clone();
            let question_holdback_release_events = question_holdback_release_events.clone();
            let question_protocol_fee_params_update_events =
                question_protocol_fee_params_update_events.clone();
            let question_creator_fee_params_update_events =
                question_creator_fee_params_update_events.clone();
            let question_profit_discount_params_update_events =
                question_profit_discount_params_update_events.clone();
            let question_maker_volume_discount_params_update_events =
                question_maker_volume_discount_params_update_events.clone();
            let fees_charged_events = fees_charged_events.clone();
            let creator_reward_withdrawal_events = creator_reward_withdrawal_events.clone();
            let protocol_fees_withdrawal_events = protocol_fees_withdrawal_events.clone();
            let holdback_withdrawal_to_protocol_events =
                holdback_withdrawal_to_protocol_events.clone();

            // New clones for added event groups
            let dispute_raised_events = dispute_raised_events.clone();
            let dispute_resolved_settlement_events = dispute_resolved_settlement_events.clone();
            let dispute_resolved_reset_events = dispute_resolved_reset_events.clone();
            let dispute_fee_updated_events = dispute_fee_updated_events.clone();
            let settlement_buffer_increment_updated_events =
                settlement_buffer_increment_updated_events.clone();
            let funds_withdrawn_events = funds_withdrawn_events.clone();

            let question_creation_credits_purchased_events =
                question_creation_credits_purchased_events.clone();
            let question_creation_credits_issued_events =
                question_creation_credits_issued_events.clone();
            let question_creation_credit_price_updated_events =
                question_creation_credit_price_updated_events.clone();
            let liquidity_credits_purchased_events = liquidity_credits_purchased_events.clone();
            let liquidity_credit_spent_events = liquidity_credit_spent_events.clone();
            let liquidity_credits_issued_events = liquidity_credits_issued_events.clone();
            let liquidity_credit_price_updated_events =
                liquidity_credit_price_updated_events.clone();
            let successful_dispute_reward_updated_events =
                successful_dispute_reward_updated_events.clone();

            let role_assigned_events = role_assigned_events.clone();
            let role_revoked_events = role_revoked_events.clone();
            let deployer_ownership_transferred_events =
                deployer_ownership_transferred_events.clone();
            let package_publish_events = package_publish_events.clone();
            let package_freeze_events = package_freeze_events.clone();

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

                    tracing::debug!("inserting {} taker fill events", taker_fill_events.len());

                    insert_taker_fill_events(pg_conn, taker_fill_events).await?;

                    tracing::debug!("inserting {} split events", split_events.len());

                    insert_split_events(pg_conn, split_events).await?;

                    tracing::debug!("inserting {} merge events", merge_events.len());

                    insert_merge_events(pg_conn, merge_events).await?;

                    tracing::debug!("inserting {} settlement events", settlement_events.len());

                    insert_settlement_events(pg_conn, settlement_events).await?;

                    tracing::debug!(
                        "inserting {} question creation events",
                        question_creation_events.len()
                    );

                    insert_question_creation_events(pg_conn, question_creation_events).await?;

                    tracing::debug!(
                        "inserting {} metadata update events",
                        metadata_update_events.len()
                    );

                    insert_metadata_update_events(pg_conn, metadata_update_events).await?;

                    tracing::debug!(
                        "inserting {} question creator whitelist events",
                        question_creator_whitelist_events.len()
                    );

                    // Insert new prediction market events
                    insert_question_creator_whitelist_events(
                        pg_conn,
                        question_creator_whitelist_events,
                    )
                    .await?;

                    tracing::debug!(
                        "inserting {} question settlement reset events",
                        question_settlement_reset_events.len()
                    );

                    insert_question_settlement_reset_events(
                        pg_conn,
                        question_settlement_reset_events,
                    )
                    .await?;

                    tracing::debug!(
                        "inserting {} settlement buffer time increased events",
                        settlement_buffer_time_increased_events.len()
                    );

                    insert_settlement_buffer_time_increased_events(
                        pg_conn,
                        settlement_buffer_time_increased_events,
                    )
                    .await?;

                    tracing::debug!(
                        "inserting {} collateral type registered events",
                        collateral_type_registered_events.len()
                    );

                    insert_collateral_type_registered_events(
                        pg_conn,
                        collateral_type_registered_events,
                    )
                    .await?;

                    tracing::debug!(
                        "inserting {} question created events",
                        question_created_events.len()
                    );

                    insert_question_created_events(pg_conn, question_created_events).await?;

                    tracing::debug!("inserting {} deposit events", deposit_events.len());

                    insert_deposit_events(pg_conn, deposit_events).await?;

                    tracing::debug!("inserting {} withdraw events", withdraw_events.len());

                    insert_withdraw_events(pg_conn, withdraw_events).await?;

                    tracing::debug!("inserting {} redemption events", redemption_events.len());

                    insert_redemption_events(pg_conn, redemption_events).await?;

                    tracing::debug!(
                        "inserting {} question taker fee withdrawal events",
                        question_taker_fee_withdrawal_events.len()
                    );

                    insert_question_taker_fee_withdrawal_events(
                        pg_conn,
                        question_taker_fee_withdrawal_events,
                    )
                    .await?;

                    tracing::debug!(
                        "inserting {} user taker fee withdrawal events",
                        user_taker_fee_withdrawal_events.len()
                    );

                    insert_user_taker_fee_withdrawal_events(
                        pg_conn,
                        user_taker_fee_withdrawal_events,
                    )
                    .await?;

                    tracing::debug!(
                        "inserting {} question creator credits events",
                        question_creator_credits_events.len()
                    );

                    insert_question_creator_credits_events(
                        pg_conn,
                        question_creator_credits_events,
                    )
                    .await?;

                    tracing::debug!(
                        "inserting {} question creator ban status change events",
                        question_creator_ban_status_change_events.len()
                    );

                    insert_question_creator_ban_status_change_events(
                        pg_conn,
                        question_creator_ban_status_change_events,
                    )
                    .await?;

                    tracing::debug!(
                        "inserting {} question holdback params update events",
                        question_holdback_params_update_events.len()
                    );

                    insert_question_holdback_params_update_events(
                        pg_conn,
                        question_holdback_params_update_events,
                    )
                    .await?;

                    tracing::debug!(
                        "inserting {} question taker fees withdrawn events",
                        question_taker_fees_withdrawn_events.len()
                    );

                    insert_question_taker_fees_withdrawn_events(
                        pg_conn,
                        question_taker_fees_withdrawn_events,
                    )
                    .await?;

                    tracing::debug!(
                        "inserting {} question holdback release events",
                        question_holdback_release_events.len()
                    );

                    insert_question_holdback_release_events(
                        pg_conn,
                        question_holdback_release_events,
                    )
                    .await?;

                    tracing::debug!(
                        "inserting {} question protocol fee params update events",
                        question_protocol_fee_params_update_events.len()
                    );

                    insert_question_protocol_fee_params_update_events(
                        pg_conn,
                        question_protocol_fee_params_update_events,
                    )
                    .await?;

                    tracing::debug!(
                        "inserting {} question creator fee params update events",
                        question_creator_fee_params_update_events.len()
                    );

                    insert_question_creator_fee_params_update_events(
                        pg_conn,
                        question_creator_fee_params_update_events,
                    )
                    .await?;

                    tracing::debug!(
                        "inserting {} question profit discount params update events",
                        question_profit_discount_params_update_events.len()
                    );

                    insert_question_profit_discount_params_update_events(
                        pg_conn,
                        question_profit_discount_params_update_events,
                    )
                    .await?;

                    tracing::debug!(
                        "inserting {} question maker volume discount params update events",
                        question_maker_volume_discount_params_update_events.len()
                    );

                    insert_question_maker_volume_discount_params_update_events(
                        pg_conn,
                        question_maker_volume_discount_params_update_events,
                    )
                    .await?;

                    tracing::debug!(
                        "inserting {} fees charged events",
                        fees_charged_events.len()
                    );

                    insert_fees_charged_events(pg_conn, fees_charged_events).await?;

                    tracing::debug!(
                        "inserting {} creator reward withdrawal events",
                        creator_reward_withdrawal_events.len()
                    );

                    insert_creator_reward_withdrawal_events(
                        pg_conn,
                        creator_reward_withdrawal_events,
                    )
                    .await?;

                    tracing::debug!(
                        "inserting {} protocol fees withdrawal events",
                        protocol_fees_withdrawal_events.len()
                    );

                    insert_protocol_fees_withdrawal_events(
                        pg_conn,
                        protocol_fees_withdrawal_events,
                    )
                    .await?;

                    // Insert new groups
                    insert_dispute_events(pg_conn, dispute_raised_events).await?;
                    insert_dispute_resolved_events(pg_conn, dispute_resolved_settlement_events)
                        .await?;
                    insert_dispute_reset_events(pg_conn, dispute_resolved_reset_events).await?;
                    insert_fees_updated_events(pg_conn, dispute_fee_updated_events).await?;
                    insert_successful_dispute_reward_updated_events(
                        pg_conn,
                        successful_dispute_reward_updated_events,
                    )
                    .await?;
                    insert_settlement_buffer_increment_updated_events(
                        pg_conn,
                        settlement_buffer_increment_updated_events,
                    )
                    .await?;
                    insert_funds_withdrawn_events(pg_conn, funds_withdrawn_events).await?;

                    insert_question_creation_credits_purchased_events(
                        pg_conn,
                        question_creation_credits_purchased_events,
                    )
                    .await?;
                    insert_question_creation_credits_issued_events(
                        pg_conn,
                        question_creation_credits_issued_events,
                    )
                    .await?;
                    insert_question_creation_credit_price_updated_events(
                        pg_conn,
                        question_creation_credit_price_updated_events,
                    )
                    .await?;
                    insert_liquidity_credits_purchased_events(
                        pg_conn,
                        liquidity_credits_purchased_events,
                    )
                    .await?;
                    insert_liquidity_credits_issued_events(
                        pg_conn,
                        liquidity_credits_issued_events,
                    )
                    .await?;
                    insert_liquidity_credit_price_updated_events(
                        pg_conn,
                        liquidity_credit_price_updated_events,
                    )
                    .await?;
                    insert_liquidity_credit_spent_events(pg_conn, liquidity_credit_spent_events)
                        .await?;

                    insert_role_assigned_events(pg_conn, role_assigned_events).await?;
                    insert_role_revoked_events(pg_conn, role_revoked_events).await?;
                    insert_deployer_ownership_transferred_events(
                        pg_conn,
                        deployer_ownership_transferred_events,
                    )
                    .await?;
                    insert_package_publish_events(pg_conn, package_publish_events).await?;
                    insert_package_freeze_events(pg_conn, package_freeze_events).await?;
                    tracing::debug!(
                        "inserting {} holdback withdrawal to protocol events",
                        holdback_withdrawal_to_protocol_events.len()
                    );

                    insert_holdback_withdrawal_to_protocol_events(
                        pg_conn,
                        holdback_withdrawal_to_protocol_events,
                    )
                    .await?;

                    Ok(())
                }
                .scope_boxed()
            })
            .await
            .is_ok()
            {
                tracing::debug!(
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
