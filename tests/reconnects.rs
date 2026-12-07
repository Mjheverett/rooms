mod support;

use std::time::Duration;

use support::cluster::Cluster;

const FAST_PRESENCE: [(&str, &str); 3] = [
    ("ROOM_PRESENCE_TTL", "2"),
    ("ROOM_HEARTBEAT", "1"),
    ("ROOM_GRACE_PERIOD", "2"),
];

#[tokio::test(flavor = "multi_thread")]
async fn a_lost_connection_keeps_the_place_and_shows_the_member_as_reconnecting() {
    let cluster = Cluster::start_with(2, &[("ROOM_CAPACITY", "2"), ("ROOM_GRACE_PERIOD", "10")]).await;
    let mut ana = cluster.node(0).guest("Ana").await.join().await;
    let bo = cluster.node(1).guest("Bo").await.join().await;

    bo.lose_connection().await;

    ana.expect_presence_of("reconnecting", "Bo").await;
    let mut cy = cluster.node(1).guest("Cy").await.join().await;
    assert_ne!(cy.room, ana.room, "Bo's held place still counts towards Capacity");
    assert_eq!(cy.expect_members().await, ["Cy"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_member_sees_who_is_reconnecting() {
    let cluster = Cluster::start_with(2, &[("ROOM_GRACE_PERIOD", "10")]).await;
    let mut ana = cluster.node(0).guest("Ana").await.join().await;
    let bo = cluster.node(1).guest("Bo").await.join().await;
    bo.lose_connection().await;
    ana.expect_presence_of("reconnecting", "Bo").await;

    let mut cy = cluster.node(1).guest("Cy").await.join().await;

    assert_eq!(cy.expect_members().await, ["Ana", "Bo (reconnecting)", "Cy"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn reconnecting_in_time_through_another_node_restores_the_same_member() {
    let cluster = Cluster::start_with(3, &[("ROOM_GRACE_PERIOD", "10")]).await;
    let mut ana = cluster.node(0).guest("Ana").await.join().await;
    let bo = cluster.node(1).guest("Bo").await;
    let lost = bo.join().await;
    let room = lost.room.clone();
    lost.lose_connection().await;
    ana.expect_presence_of("reconnecting", "Bo").await;

    let mut back = bo.via(cluster.node(2)).open(&room).await;

    assert_eq!(back.expect_members().await, ["Ana", "Bo"]);
    ana.expect_presence_of("reconnected", "Bo").await;
    back.send("I'm back").await;
    ana.expect_message("Bo", "I'm back").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_member_who_doesnt_reconnect_in_time_leaves() {
    let cluster = Cluster::start_with(2, &FAST_PRESENCE).await;
    let mut ana = cluster.node(0).guest("Ana").await.join().await;
    let bo = cluster.node(1).guest("Bo").await;
    let lost = bo.join().await;
    let room = lost.room.clone();

    lost.lose_connection().await;

    ana.expect_presence_of("reconnecting", "Bo").await;
    ana.expect_presence_of("left", "Bo").await;
    assert_eq!(bo.connect_to(&room).await, Err(403), "leaving is final");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_room_whose_members_are_all_reconnecting_stays_open_until_their_grace_periods_end() {
    let cluster = Cluster::start_with(2, &FAST_PRESENCE).await;
    let ana = cluster.node(0).guest("Ana").await;
    let lost = ana.join().await;
    let room = lost.room.clone();

    lost.lose_connection().await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut back = ana.via(cluster.node(1)).open(&room).await;
    assert_eq!(back.expect_members().await, ["Ana"]);

    back.lose_connection().await;
    tokio::time::sleep(Duration::from_millis(3_500)).await;
    assert_eq!(ana.connect_to(&room).await, Err(403), "the empty Room closed");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replaced_connection_is_told_not_to_reconnect() {
    let cluster = Cluster::start(2).await;
    let ana = cluster.node(0).guest("Ana").await;
    let mut first = ana.join().await;

    let _second = ana.via(cluster.node(1)).open(&first.room).await;

    assert_eq!(first.expect_close_code().await, 4001);
}

#[tokio::test(flavor = "multi_thread")]
async fn killing_a_node_puts_its_members_into_their_grace_period() {
    let mut cluster = Cluster::start_processes(3, &FAST_PRESENCE).await;
    let mut ana = cluster.node(0).guest("Ana").await.join().await;
    let bo = cluster.node(1).guest("Bo").await;
    let mut bo_on_killed_node = bo.join().await;
    let mut cy_on_killed_node = cluster.node(1).guest("Cy").await.join().await;
    let room = ana.room.clone();

    cluster.kill(1);

    bo_on_killed_node.expect_broken().await;
    cy_on_killed_node.expect_broken().await;
    ana.expect_presence_of("reconnecting", "Bo").await;
    ana.expect_presence_of("reconnecting", "Cy").await;

    let mut back = bo.via(cluster.node(2)).open(&room).await;
    assert_eq!(back.expect_members().await, ["Ana", "Bo", "Cy (reconnecting)"]);
    ana.expect_presence_of("reconnected", "Bo").await;
    ana.expect_presence_of("left", "Cy").await;
    back.expect_presence_of("left", "Cy").await;
}
